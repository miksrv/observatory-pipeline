"""
modules/forced_photometry.py — Forced photometry / reverse matching (precovery).

The single public entry point is:

    await forced_photometry.run(...) -> list[dict]

A second, independent pass run AFTER catalog_matcher.py's forward matching
(and photometry.py's zero-point calibration): for every Gaia DR3 star and
every MPC/SkyBot object within this frame's footprint that has no
corresponding entry in `sources`, measure the flux at that exact predicted
pixel position anyway, instead of silently treating it as "not detected".
This closes two gaps forward matching alone leaves open:

  - A star/object genuinely too faint for the blind SEP extraction's
    necessarily-high detection threshold (SEP_DETECT_THRESH) to have found
    at all ("precovery" in MPC terminology for solar-system objects). Forced
    photometry tests exactly one hypothesis (a specific known position)
    rather than scanning every independent resolution element in the frame
    for an unknown number of sources, so a much lower significance is
    statistically justified here (the "look-elsewhere effect" — see
    FORCED_PHOTOMETRY_MIN_SNR in config.py).
  - A star bright enough to detect that the blind extractor's own star
    filter (elongation/FWHM/SNR bounds), a WCS residual, or streak masking
    happened to miss anyway — forced photometry recovers these "for free"
    since it never depends on SEP having found the source in the first
    place.

Scope decisions for this pass:
  - Catalogs: Gaia DR3 + MPC/SkyBot only. 2MASS/Pan-STARRS are not forced
    here (still available via forward matching in catalog_matcher.py) —
    left for a possible future pass.
  - Gaia only on a calibrated frame: without a zero point a forced Gaia
    measurement has no magnitude, so only MPC objects are forced there.
  - A genuine non-detection (flux consistent with zero within the noise,
    below FORCED_PHOTOMETRY_MIN_SNR) is silently dropped, not reported as an
    "upper limit" — the API's source payload (docs/API.md §2) has no field
    to distinguish a real magnitude from an upper limit, and adding one
    would be a separate, cross-repo change to observatory-api's schema, not
    made here.
  - No new network queries: the Gaia/MPC field lists are the exact same ones
    catalog_matcher.match() already fetched for forward matching (see that
    module's get_gaia_stars()/get_mpc_objects(), which are cache hits when
    called right after match() in the same frame's processing) — this
    module only ever does local pixel-position math and aperture photometry
    on data already on disk.

Reuses aperture-photometry math from modules/photometry.py (aperture/annulus
sizing from FWHM, net-flux and flux-error formulas) — duplicated by hand
rather than imported, the same convention modules/qc.py and
modules/subtraction.py already use for astrometry.py's streak-mask helper:
kept in sync by hand rather than introducing a shared dependency between two
independently evolving detection paths.

Errors anywhere in this module are caught and logged; a failure here never
crashes frame processing — same convention as every other pipeline stage.
"""

from __future__ import annotations

import logging
import math
import os

import astropy.io.fits as fits
import numpy as np
from astropy.stats import SigmaClip, sigma_clipped_stats
from astropy.time import Time
from astropy.wcs import WCS
from photutils.aperture import ApertureStats, CircularAnnulus, CircularAperture, aperture_photometry

import config
from modules import fits_header

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _propagate_gaia_position(star: dict, obs_jyear: float | None) -> tuple[float, float]:
    """
    Return (ra, dec) in decimal degrees, proper-motion-corrected from the
    star's Gaia ref_epoch to obs_jyear when both pmra/pmdec and obs_jyear are
    available; otherwise returns the star's catalog position unchanged.

    pmra is Gaia's own convention: proper motion in the RA direction already
    multiplied by cos(dec) (mu_alpha* = dalpha/dt * cos(dec)), so dividing
    back out by cos(dec) here recovers the actual angular RA offset. Ignores
    parallax and perspective acceleration — this is meant to land an
    aperture on the right star, not to be a precision astrometric
    correction.
    """
    ra = float(star["ra"])
    dec = float(star["dec"])
    pmra = star.get("pmra")
    pmdec = star.get("pmdec")
    if obs_jyear is None or pmra is None or pmdec is None:
        return ra, dec

    dt_years = obs_jyear - float(star.get("ref_epoch") or 2016.0)
    if dt_years == 0.0:
        return ra, dec

    cos_dec = math.cos(math.radians(dec))
    if abs(cos_dec) < 1e-9:
        return ra, dec  # at the pole — cos(dec) division would blow up; skip correction

    d_ra_deg = (pmra / 1000.0 / 3600.0) * dt_years / cos_dec
    d_dec_deg = (pmdec / 1000.0 / 3600.0) * dt_years

    return ra + d_ra_deg, dec + d_dec_deg


# Plausible range for a real sensor's electrons-per-ADU conversion factor —
# duplicated from modules/photometry.py, same convention as the aperture /
# net-flux formulas below. See config.PHOTOMETRY_GAIN_E_PER_ADU.
_GAIN_MIN_E_PER_ADU: float = 0.05
_GAIN_MAX_E_PER_ADU: float = 20.0


def _resolve_gain(hdr, fits_filename: str, override: float | None = None) -> float:
    """
    Resolve this frame's sensor gain in electrons per ADU — a hand-duplicated
    copy of modules/photometry.py's _resolve_gain(), kept in sync by hand the
    same way this module's aperture/net-flux formulas already are. See that
    function's docstring for the EGAIN-before-GAIN preference and why a value
    outside the plausible range is rejected rather than trusted.
    """
    candidates: list[tuple[str, object]] = []
    if override is not None:
        candidates.append(("caller", override))
    if config.PHOTOMETRY_GAIN_E_PER_ADU is not None:
        candidates.append(("PHOTOMETRY_GAIN_E_PER_ADU", config.PHOTOMETRY_GAIN_E_PER_ADU))
    if hdr is not None:
        for key in ("EGAIN", "GAIN"):
            try:
                value = hdr.get(key)
            except Exception:
                value = None
            if value is not None:
                candidates.append((key, value))

    for origin, value in candidates:
        try:
            gain = float(value)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(gain):
            continue
        if _GAIN_MIN_E_PER_ADU <= gain <= _GAIN_MAX_E_PER_ADU:
            return gain
        logger.warning(
            "forced_photometry: %s=%s is outside the plausible %.2f-%.1f "
            "e-/ADU range — ignoring it  file=%s",
            origin, value, _GAIN_MIN_E_PER_ADU, _GAIN_MAX_E_PER_ADU,
            fits_filename,
        )

    return 1.0


def _sky_sigma_clip() -> SigmaClip | None:
    """
    The sigma-clipper applied to the sky annulus — a hand-duplicated copy of
    modules/photometry.py's helper of the same name, kept in sync by hand the
    same way this module's aperture/net-flux formulas already are.
    """
    sigma = config.PHOTOMETRY_SKY_SIGMA_CLIP
    if sigma is None or sigma <= 0:
        return None
    return SigmaClip(sigma=float(sigma), maxiters=5)


def _blend_radius_arcsec(psf_fwhm_arcsec: float | None) -> float:
    """
    How close another catalog entry may be before a forced measurement is
    considered blended, in arcsec. 0 when the check is disabled or the frame's
    FWHM is unknown — without a PSF width there is no scale to judge
    "close" against.
    """
    factor = config.FORCED_PHOTOMETRY_BLEND_FWHM
    if factor <= 0 or not psf_fwhm_arcsec or psf_fwhm_arcsec <= 0:
        return 0.0
    return factor * float(psf_fwhm_arcsec)


def _unit_vectors(ra_deg: np.ndarray, dec_deg: np.ndarray) -> np.ndarray:
    """Points on the unit sphere, so a k-d tree's chord distance follows angular separation."""
    ra = np.radians(ra_deg)
    dec = np.radians(dec_deg)
    return np.column_stack((np.cos(dec) * np.cos(ra), np.cos(dec) * np.sin(ra), np.sin(dec)))


def _blend_lookup(
    positions: list[tuple[float, float]],
    radius_arcsec: float,
):
    """
    Return a callable answering "is there another of these positions within
    `radius_arcsec` of (ra, dec)?".

    Forced photometry measures a fixed aperture at a catalog position without
    asking what else is in it. Two stars closer than a couple of FWHM share
    most of their light, so the measurement is really the pair's combined
    flux, reported as one star's magnitude with nothing on the wire to say
    otherwise (audit 2026-08-18, finding M8). Such a position is skipped
    rather than reported: the schema has no field for "blended", and a
    contaminated magnitude presented as a clean one is worse than a missing
    recovery — the same reasoning that drops a below-threshold measurement
    instead of calling it an upper limit.

    Built once over every catalog entry in the field, so the cost is one
    tree build rather than a scan per position. Returns a callable that always
    says False when the check is disabled or there is nothing to compare
    against.
    """
    if radius_arcsec <= 0 or len(positions) < 2:
        return lambda ra, dec: False

    try:
        import astropy.units as u
        from astropy.coordinates import SkyCoord
        from scipy.spatial import cKDTree

        ra_deg = np.array([p[0] for p in positions], dtype=float)
        dec_deg = np.array([p[1] for p in positions], dtype=float)
        # A corrupt entry (NaN position) is no neighbour; it must not cost the
        # whole frame its blend check.
        keep = np.isfinite(ra_deg) & np.isfinite(dec_deg)
        ra_deg, dec_deg = ra_deg[keep], dec_deg[keep]
        if len(ra_deg) < 2:
            return lambda ra, dec: False
        tree = cKDTree(_unit_vectors(ra_deg, dec_deg))
    except Exception as exc:
        logger.debug("forced_photometry: blend lookup unavailable (%s)", exc)
        return lambda ra, dec: False

    # The tree finds the few entries near the target by chord length over a
    # slightly wider angle; the exact separation then decides, as the scan
    # over every entry did (that scan cost targets × entries: 30 min on a
    # Milky Way frame once Gaia returned 200 000 stars).
    search_chord = 2.0 * np.sin(np.radians(radius_arcsec * 1.01 / 3600.0) / 2.0) + 1e-12

    def _is_blended(ra: float, dec: float) -> bool:
        try:
            near = tree.query_ball_point(_unit_vectors(np.array([ra]), np.array([dec]))[0], r=search_chord)
            if len(near) < 2:
                return False
            target = SkyCoord(ra=ra * u.deg, dec=dec * u.deg)
            separations = target.separation(SkyCoord(ra=ra_deg[near] * u.deg, dec=dec_deg[near] * u.deg)).arcsec
            # The position itself is in the catalog, so its own zero
            # separation has to be discounted — anything else inside the
            # radius is a neighbour.
            return bool(np.sum(separations <= radius_arcsec) > 1)
        except Exception:
            return False

    return _is_blended


def _aperture_max(data: np.ndarray, x_px: float, y_px: float, radius: float) -> float:
    """
    The largest raw value inside the circular photometric aperture at
    (x_px, y_px) — the pixels that actually contribute flux.

    Falls back to the bounding square's maximum if the circular mask can't be
    built, which is the previous, stricter behaviour: erring toward rejecting
    a measurement is the safe direction here.
    """
    r = int(math.ceil(radius))
    x0, x1 = int(x_px) - r, int(x_px) + r + 1
    y0, y1 = int(y_px) - r, int(y_px) + r + 1
    patch = data[y0:y1, x0:x1]
    if patch.size == 0:
        return float("inf")

    try:
        yy, xx = np.mgrid[y0:y1, x0:x1]
        inside = (xx - x_px) ** 2 + (yy - y_px) ** 2 <= radius ** 2
        if not inside.any():
            return float(np.max(patch))
        return float(np.max(patch[inside]))
    except Exception:
        return float(np.max(patch))


def _measure_at_pixel(
    data_sub: np.ndarray,
    raw_data: np.ndarray,
    x_px: float,
    y_px: float,
    ap_radius: float,
    annulus_inner: float,
    annulus_outer: float,
    sky_sigma: float,
    gain_e_per_adu: float = 1.0,
    saturation_adu: float | None = None,
) -> tuple[float, float] | None:
    """
    Aperture-photometer a single fixed position. Mirrors modules/photometry.py's
    per-source measurement math (aperture/annulus sizing, net-flux, flux-error
    formulas) — duplicated by hand rather than shared, same convention as the
    streak-mask helper duplicated between astrometry.py/qc.py/subtraction.py.

    Returns (net_flux, flux_err), or None if the annulus falls even partially
    outside data_sub's bounds, or any pixel under the aperture is at/above
    *saturation_adu* (the file's own threshold, `fits_header.saturation_adu()`;
    None → SATURATION_ADU) — a forced measurement on a saturated core is exactly as
    physically meaningless as it is for a blindly-detected source (see
    photometry.py's own saturated-source handling).
    """
    naxis2, naxis1 = data_sub.shape

    r = int(math.ceil(annulus_outer)) + 1
    x0, x1 = int(x_px) - r, int(x_px) + r + 1
    y0, y1 = int(y_px) - r, int(y_px) + r + 1
    if x0 < 0 or y0 < 0 or x1 > naxis1 or y1 > naxis2:
        return None  # too close to the edge for the full annulus to fit

    # Saturation is checked inside the PHOTOMETRIC APERTURE, not across the
    # square that bounds the annulus. The square is nearly twice the area of
    # the circle it contains, and most of that surplus sits in the corners —
    # the part of the neighbourhood that contributes nothing to the flux. A
    # bright star there discarded a perfectly good recovery for a pixel the
    # measurement never touches (audit 2026-08-18, finding M7). The annulus
    # is deliberately not included either: a saturated pixel in the sky ring
    # biases the background estimate but does not clip the source's own core,
    # and the sigma clip on the annulus stats (H7) already handles it.
    if saturation_adu is None:
        saturation_adu = config.SATURATION_ADU
    if _aperture_max(raw_data, x_px, y_px, ap_radius) >= saturation_adu:
        return None

    position = (x_px, y_px)
    aperture = CircularAperture(position, r=ap_radius)
    annulus = CircularAnnulus(position, r_in=annulus_inner, r_out=annulus_outer)

    # Sigma-clipped for the same reason photometry.py's identical annulus is
    # (audit 2026-08-18, finding H7): an unclipped median takes in whatever
    # neighbour, cosmic ray or galaxy light falls in the ring, and subtracts
    # it straight out of the source's flux.
    ann_stats = ApertureStats(data_sub, annulus, sigma_clip=_sky_sigma_clip())
    sky_per_px = float(ann_stats.median)

    phot_table = aperture_photometry(data_sub, aperture)
    ap_sum = float(phot_table["aperture_sum"][0])
    ap_area = float(aperture.area)

    net_flux = ap_sum - sky_per_px * ap_area
    # Poisson term divided by the gain: the aperture sum is in ADU, but shot
    # noise is Poissonian in electrons — see photometry.py's own comment on
    # the identical formula, and audit 2026-08-18 finding C7 for what the
    # implicit gain=1 assumption cost this module specifically (an
    # overstated flux_err understates the significance, so real faint
    # recoveries were dropped against FORCED_PHOTOMETRY_MIN_SNR — defeating
    # the entire point of precovery).
    flux_err = math.sqrt(abs(net_flux) / gain_e_per_adu + ap_area * sky_sigma ** 2)
    return net_flux, flux_err


def _inconsistent_with_catalog(mag_calibrated: float | None, catalog_mag: float | None) -> bool:
    """
    Whether a forced recovery's calibrated magnitude is too far from the
    catalog star's own to be a measurement of that star — see
    FORCED_PHOTOMETRY_MAX_CATALOG_DEVIATION_MAG. Undecidable (no calibration,
    no catalog magnitude, check disabled) means "not inconsistent".
    """
    limit = config.FORCED_PHOTOMETRY_MAX_CATALOG_DEVIATION_MAG
    if limit <= 0 or mag_calibrated is None or catalog_mag is None:
        return False
    try:
        deviation = abs(float(mag_calibrated) - float(catalog_mag))
    except (TypeError, ValueError):
        return False
    return math.isfinite(deviation) and deviation > limit


def _build_result(
    ra: float,
    dec: float,
    catalog_name: str,
    catalog_id: str,
    catalog_mag: float | None,
    object_type: str,
    net_flux: float,
    flux_err: float,
    mag_instrumental: float,
    mag_err: float,
    zero_point: float | None,
    zero_point_err: float | None,
    fwhm_arcsec: float | None,
    near_edge: bool,
    color: float | None = None,
    color_term: float = 0.0,
    color_ref: float | None = None,
    color_scatter: float = 0.0,
) -> dict:
    """
    Assemble one forced-photometry result in the same shape as an ordinary source dict.

    The colour handling mirrors modules/photometry.py's exactly (audit
    2026-08-18, finding H5): a source whose own Gaia BP-RP colour is known
    gets the frame's fitted colour term applied to it, and one whose colour is
    unknown — every MPC object, and any Gaia star with no BP/RP photometry —
    uses the zero point as it stands, which is defined at the reference set's
    median colour, with `mag_err` widened by what the colour term can move
    across that set's own colour spread.
    """
    calibrated = zero_point is not None

    mag_calibrated: float | None = None
    if calibrated:
        mag_calibrated = mag_instrumental + zero_point
        if color_term and color_ref is not None and color is not None and math.isfinite(color):
            mag_calibrated += color_term * (color - color_ref)
        elif color_term:
            color_unc = abs(color_term) * color_scatter
            mag_err = math.sqrt(mag_err ** 2 + color_unc ** 2)

    return {
        "ra": ra,
        "dec": dec,
        "flux": net_flux,
        "fwhm": fwhm_arcsec,
        "elongation": 1.0,  # not independently measured — a fixed aperture assumes a point source
        "saturated": False,  # _measure_at_pixel() already rejects a saturated position outright
        "near_edge": near_edge,
        "catalog_name": catalog_name,
        "catalog_id": catalog_id,
        "catalog_mag": catalog_mag,
        "object_type": object_type,
        "flux_aperture": net_flux,
        "flux_err": flux_err,
        "mag_instrumental": mag_instrumental,
        "mag_calibrated": mag_calibrated,
        "mag_err": mag_err,
        "calibrated": calibrated,
        "edge_flag": near_edge,
        "zero_point": zero_point,
        "zero_point_err": zero_point_err,
        "_from_subtraction": False,
        # Leading underscore — internal-only for v1 (see module docstring on
        # why this is not yet persisted on the wire); api_client's
        # _to_wire_source() strips it before POST /frames/{id}/sources.
        "_forced_photometry": True,
    }


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

async def run(
    fits_path: str,
    sources: list[dict],
    gaia_stars: list[dict],
    mpc_objects: list[dict],
    wcs: WCS | None,
    naxis1: int | None,
    naxis2: int | None,
    zero_point: float | None,
    zero_point_err: float | None,
    obs_time: str | None,
    psf_fwhm_arcsec: float | None = None,
    gain: float | None = None,
    color_term: float = 0.0,
    color_ref: float | None = None,
    color_scatter: float = 0.0,
) -> list[dict]:
    """
    Force-measure every catalog star/MPC object not already present in
    `sources`, at its predicted pixel position.

    Parameters
    ----------
    fits_path:
        Absolute path to the FITS file — opened again here (same convention
        as photometry.py) for the raw pixel data.
    sources:
        This frame's already-matched source list (astrometry.solve() +
        catalog_matcher.match(), post-dedup) — used only to build the set of
        already-catalogued identities to skip; never mutated.
    gaia_stars:
        The Gaia DR3 field list from catalog_matcher.get_gaia_stars() — the
        same list match() already fetched for forward matching/WCS offset
        correction.
    mpc_objects:
        The MPC/SkyBot field list from catalog_matcher.get_mpc_objects() —
        already filtered by MPC_MAG_LIMIT (see that module's _query_mpc()),
        so no separate depth cutoff is applied to it here.
    wcs:
        This frame's solved WCS (astrometry.solve()'s `wcs`). Nothing here
        runs when this is None — the pass is meaningless without a plate
        solve.
    naxis1, naxis2:
        Frame dimensions in pixels, for the near_edge geometry flag (same
        convention as astrometry.py/subtraction.py). Recomputed from the
        opened FITS data if not provided.
    zero_point, zero_point_err:
        This frame's Gaia DR3 photometric zero-point from photometry.py's
        own calibration step (pipeline.py reads it off any already-measured
        source's "zero_point" field). None (narrowband, 8-bit, failed
        calibration) means no Gaia position is forced at all — the result
        would carry no magnitude; Gaia stars still count as blend
        neighbours. MPC objects are still forced, with mag_calibrated None.
    obs_time:
        ISO 8601 observation timestamp — used to proper-motion-correct Gaia
        positions to this frame's actual epoch. MPC positions need no such
        correction; SkyBot already returns them at the exact obs_time.
    psf_fwhm_arcsec:
        This frame's own measured stellar PSF FWHM (qc.py's fwhm_median, in
        arcsec — same value astrometry.solve()/subtraction.run() receive).
        Sets the fixed aperture/annulus radii, same formula as
        photometry.py. Falls back to a fixed 3-pixel FWHM assumption when
        unavailable (mirrors photometry.py's own fallback).
    gain:
        Sensor gain in electrons per ADU for the Poisson term of the flux
        error. None (the default) resolves it from
        config.PHOTOMETRY_GAIN_E_PER_ADU, then from the frame's own
        EGAIN/GAIN header — see _resolve_gain().
    color_term, color_ref, color_scatter:
        The colour part of the same photometric solution, read off an
        already-measured source's "_color_term"/"_color_ref"/"_color_scatter"
        the way zero_point is (see photometry._compute_zero_point()). The
        defaults (0.0 / None / 0.0) mean "no colour term was fitted for this
        frame" and reproduce the plain zero-point behaviour exactly.

    Returns
    -------
    list[dict]
        New source dicts, shaped like an ordinary catalog-matched source —
        ready to be appended to `sources` and flow through pipeline.py's
        existing "mag"/"_filter" tagging, API posting, and anomaly detection
        unchanged. [] on any failure, when FORCED_PHOTOMETRY_ENABLED is
        false, or when there is nothing eligible to force.

        A measurement whose significance (net_flux / flux_err) is below
        FORCED_PHOTOMETRY_MIN_SNR is a non-detection and is NOT included —
        see this module's docstring for why it isn't reported as an upper
        limit either.
    """
    fits_filename = os.path.basename(fits_path)

    if not config.FORCED_PHOTOMETRY_ENABLED:
        return []

    if wcs is None or (not gaia_stars and not mpc_objects):
        return []

    already_matched_gaia = {
        s["catalog_id"] for s in sources
        if s.get("catalog_name") == "Gaia DR3" and s.get("catalog_id")
    }
    already_matched_mpc = {
        s["catalog_id"] for s in sources
        if s.get("catalog_name") == "MPC" and s.get("catalog_id")
    }

    # Without a zero point (narrowband or 8-bit frame, failed calibration) a
    # forced Gaia measurement carries no magnitude: `mag` stays None, so it
    # adds nothing to a light curve and only says "the star is there". On an
    # Ha frame of NGC6992 that was 15 919 of 18 000 rows. Gaia stars still
    # serve as blend neighbours below; MPC objects are still forced, since a
    # mover's position is worth recording without a magnitude.
    if zero_point is None:
        eligible_gaia: list[dict] = []
        if gaia_stars:
            logger.info(
                "forced_photometry: no zero point for %s — Gaia positions skipped, "
                "only MPC objects are forced", fits_filename,
            )
    else:
        eligible_gaia = [
            g for g in gaia_stars
            if g.get("source_id") not in already_matched_gaia
            and g.get("phot_g_mean_mag", math.inf) <= config.FORCED_PHOTOMETRY_MAG_LIMIT
        ]
    eligible_mpc = [
        m for m in mpc_objects
        if m.get("designation") not in already_matched_mpc
    ]

    if not eligible_gaia and not eligible_mpc:
        return []

    try:
        with fits.open(fits_path, mode="readonly", ignore_missing_simple=True) as hdul:
            hdr = hdul[0].header
            # Before the data is touched — see fits_header.integer_ceiling_adu().
            saturation_adu = fits_header.saturation_adu(hdr)
            raw_data = hdul[0].data
    except Exception as exc:
        logger.warning("forced_photometry: failed to open %s: %s", fits_path, exc)
        return []

    gain_e_per_adu = _resolve_gain(hdr, fits_filename, override=gain)

    if raw_data is None:
        return []

    try:
        data = np.ascontiguousarray(raw_data.astype(np.float64))
        _, sky_median, sky_sigma = sigma_clipped_stats(data, sigma=3.0)
        sky_median = float(sky_median)
        sky_sigma = float(sky_sigma)
    except Exception as exc:
        logger.warning("forced_photometry: background stats failed for %s: %s", fits_path, exc)
        return []

    data_sub = data - sky_median
    naxis2_actual, naxis1_actual = data.shape
    naxis1 = naxis1 or naxis1_actual
    naxis2 = naxis2 or naxis2_actual

    try:
        # Geometric mean of both axes — same as photometry._pixel_scale_from_wcs().
        ps_matrix = wcs.pixel_scale_matrix
        pixel_scale_arcsec = float(np.sqrt(
            np.hypot(ps_matrix[0, 0], ps_matrix[1, 0]) * np.hypot(ps_matrix[0, 1], ps_matrix[1, 1])
        )) * 3600.0
    except Exception:
        pixel_scale_arcsec = 0.0

    if psf_fwhm_arcsec and pixel_scale_arcsec > 0:
        fwhm_px = psf_fwhm_arcsec / pixel_scale_arcsec
    else:
        fwhm_px = 3.0  # same fallback as photometry.py's measure()

    ap_radius = 2.0 * fwhm_px
    annulus_inner = 4.0 * fwhm_px
    annulus_outer = 6.0 * fwhm_px

    margin_x = config.EDGE_MARGIN_FRAC * naxis1
    margin_y = config.EDGE_MARGIN_FRAC * naxis2

    obs_jyear: float | None = None
    if obs_time:
        try:
            obs_jyear = Time(obs_time).jyear
        except Exception as exc:
            logger.debug("forced_photometry: could not parse obs_time=%r: %s", obs_time, exc)

    # Every catalog entry in this field, for the blend check below — the
    # neighbour that contaminates an aperture need not be one this pass is
    # forcing; an already-detected star is just as bright.
    #
    # Gaia neighbours are propagated to the observation epoch exactly as the
    # forced targets themselves are, a few lines down. At their catalog epoch
    # a high-proper-motion star's own entry can sit further from where it is
    # being measured than the blend radius, so the lookup stops recognising
    # the self-match — and then rejects the measurement as "blended" against
    # the star's own stale position. Both sides of the comparison have to be
    # at the same epoch for it to mean anything.
    blend_radius = _blend_radius_arcsec(psf_fwhm_arcsec)
    neighbour_positions: list[tuple[float, float]] = []
    if blend_radius > 0:
        for star in gaia_stars:
            try:
                neighbour_positions.append(_propagate_gaia_position(star, obs_jyear))
            except (KeyError, TypeError, ValueError):
                continue
        for obj in mpc_objects:
            try:
                neighbour_positions.append((float(obj["ra"]), float(obj["dec"])))
            except (KeyError, TypeError, ValueError):
                continue
    is_blended = _blend_lookup(neighbour_positions, blend_radius)

    results: list[dict] = []
    n_below_snr = 0
    n_unmeasurable = 0
    n_blended = 0
    n_inconsistent = 0

    def _try_measure(ra: float, dec: float) -> tuple[float, float, float, float] | None:
        """Project (ra, dec) to a pixel and measure it, or None if out of bounds/unmeasurable."""
        try:
            x_px, y_px = (float(v) for v in wcs.all_world2pix([[ra, dec]], 0)[0])
        except Exception:
            return None
        if not (0 <= x_px < naxis1 and 0 <= y_px < naxis2):
            return None
        measured = _measure_at_pixel(
            data_sub, data, x_px, y_px, ap_radius, annulus_inner, annulus_outer, sky_sigma,
            gain_e_per_adu, saturation_adu=saturation_adu,
        )
        if measured is None:
            return None
        net_flux, flux_err = measured
        return x_px, y_px, net_flux, flux_err

    # ------------------------------------------------------------------
    # Gaia DR3 — proper-motion-corrected position, standard star photometry
    # ------------------------------------------------------------------
    for star in eligible_gaia:
        ra, dec = _propagate_gaia_position(star, obs_jyear)
        if is_blended(ra, dec):
            n_blended += 1
            continue
        measured = _try_measure(ra, dec)
        if measured is None:
            n_unmeasurable += 1
            continue
        x_px, y_px, net_flux, flux_err = measured

        if flux_err <= 0 or net_flux <= 0 or (net_flux / flux_err) < config.FORCED_PHOTOMETRY_MIN_SNR:
            n_below_snr += 1
            continue

        near_edge = (
            x_px < margin_x or x_px > naxis1 - margin_x
            or y_px < margin_y or y_px > naxis2 - margin_y
        )
        result = _build_result(
            ra, dec, "Gaia DR3", star["source_id"], star["phot_g_mean_mag"], "STAR",
            net_flux, flux_err,
            -2.5 * math.log10(net_flux), 1.0857 * flux_err / net_flux,
            zero_point, zero_point_err, psf_fwhm_arcsec, near_edge,
            color=star.get("bp_rp"),
            color_term=color_term, color_ref=color_ref, color_scatter=color_scatter,
        )
        # The recovery claims "this flux is that star's". A calibrated
        # magnitude far from the star's own G says the aperture measured
        # something else — see FORCED_PHOTOMETRY_MAX_CATALOG_DEVIATION_MAG.
        if _inconsistent_with_catalog(result["mag_calibrated"], star.get("phot_g_mean_mag")):
            n_inconsistent += 1
            continue
        results.append(result)

    # ------------------------------------------------------------------
    # MPC / SkyBot — position already at obs_time, no PM correction needed
    # ------------------------------------------------------------------
    for obj in eligible_mpc:
        ra, dec = float(obj["ra"]), float(obj["dec"])
        if is_blended(ra, dec):
            n_blended += 1
            continue
        measured = _try_measure(ra, dec)
        if measured is None:
            n_unmeasurable += 1
            continue
        x_px, y_px, net_flux, flux_err = measured

        if flux_err <= 0 or net_flux <= 0 or (net_flux / flux_err) < config.FORCED_PHOTOMETRY_MIN_SNR:
            n_below_snr += 1
            continue

        near_edge = (
            x_px < margin_x or x_px > naxis1 - margin_x
            or y_px < margin_y or y_px > naxis2 - margin_y
        )
        results.append(_build_result(
            ra, dec, "MPC", obj["designation"], None, obj.get("object_type") or "ASTEROID",
            net_flux, flux_err,
            -2.5 * math.log10(net_flux), 1.0857 * flux_err / net_flux,
            zero_point, zero_point_err, psf_fwhm_arcsec, near_edge,
            # A solar system object has no catalogued colour — the zero point
            # at the reference colour is the best available, with the colour
            # term's own reach folded into mag_err.
            color=None,
            color_term=color_term, color_ref=color_ref, color_scatter=color_scatter,
        ))

    if results or n_below_snr or n_unmeasurable or n_blended or n_inconsistent:
        logger.info(
            "Forced photometry: %d eligible Gaia + %d eligible MPC position(s) -> "
            "%d recovered, %d below FORCED_PHOTOMETRY_MIN_SNR=%.1f, %d unmeasurable "
            "(saturated/edge/out-of-bounds), %d off the catalog magnitude by more "
            "than %.1f mag, %d blended within %.2f\"  file=%s",
            len(eligible_gaia), len(eligible_mpc), len(results),
            n_below_snr, config.FORCED_PHOTOMETRY_MIN_SNR, n_unmeasurable,
            n_inconsistent, config.FORCED_PHOTOMETRY_MAX_CATALOG_DEVIATION_MAG,
            n_blended, blend_radius,
            fits_filename,
        )

    return results
