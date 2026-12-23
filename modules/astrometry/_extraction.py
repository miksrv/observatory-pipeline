"""
modules/astrometry/_extraction.py — Step 4: sep source extraction, star
filtering, and the "sources"/"sources_all" split.

Internal helper only — not part of this package's public surface.
"""

from __future__ import annotations

import logging
import math

import astropy.io.fits as fits
import numpy as np
import sep
from astropy.wcs import WCS

import config
from modules import fits_header

from ._streak import _build_streak_mask

logger = logging.getLogger(__name__)

# The narrowest second-moment semi-minor axis a pixel grid can express:
# 1/sqrt(12) px, the standard deviation of a uniform distribution across one
# pixel. `sep` can report a smaller — even exactly zero — `b` for a
# degenerate fit (a detection lying along a single pixel row, a cosmic-ray
# track, a bad column), and `a / b` then depends entirely on whatever
# epsilon is substituted to avoid dividing by zero. The old sentinels (1e-6
# here, 0.001 in _detect_diff_sources) turned such a fit into an elongation
# of 10^3-10^6, a number that is not a measurement of anything but clears
# every elongation threshold in the pipeline on the way to being persisted
# as the source's shape (audit 2026-08-18, finding L4).
#
# Clamping at the pixel limit instead caps the ratio at `a / 0.2887` — how
# elongated the feature would be if it were exactly one pixel wide, which is
# the most elongated it can honestly be claimed to be. A feature now has to
# be genuinely long in `a` to read as a trail, which is what the thresholds
# were written to mean.
#
# Hand-duplicated across modules/qc.py, modules/subtraction.py,
# modules/astrometry/_streak.py and modules/astrometry/_extraction.py, the
# same convention those four already follow for the streak-mask helper
# itself. Keep them in sync.
_MIN_SEMI_MINOR_PX: float = 1.0 / math.sqrt(12.0)   # ~= 0.2887


def _extract_sources(
    fits_path: str,
    wcs: WCS,
    pixel_scale_arcsec: float,
    naxis1: int,
    naxis2: int,
    psf_fwhm_arcsec: float | None,
    fits_filename: str,
) -> tuple[list[dict], list[dict]]:
    """
    Run sep source extraction (after streak masking) and split the result
    into the strict ``sources`` star filter and the loose ``sources_all``
    detection list.

    Before extraction, a coarse streak-masking pre-pass (see
    ``_streak._build_streak_mask()``) removes satellite/aircraft trails and
    bright-star diffraction-spike arms from the image so they cannot
    fragment into spurious point-like "stars" in either list.

    Returns
    -------
    tuple[list[dict], list[dict]]
        (sources, sources_all) — see ``__init__.py``'s ``solve()`` docstring
        for the field shape of each source dict.
    """
    with fits.open(fits_path) as hdul:
        # Before the data is touched — astropy rewrites BITPIX/BZERO once it
        # scales it (see fits_header.integer_ceiling_adu()).
        saturation_adu = fits_header.saturation_adu(hdul[0].header)
        data: np.ndarray = np.ascontiguousarray(
            hdul[0].data.astype(np.float64)
        )

    bkg = sep.Background(data)
    data_sub: np.ndarray = data - bkg

    # Streak masking — satellite/aircraft trails and diffraction-spike
    # arms, run BEFORE the real point-source extraction below so they
    # can never fragment into false stars. See config.STREAK_* and
    # _build_streak_mask()'s docstring.
    streak_result = _build_streak_mask(data_sub, bkg.globalrms, pixel_scale_arcsec)
    streak_mask = streak_result[0] if streak_result is not None else None
    streak_features = streak_result[1] if streak_result is not None else []
    if streak_mask is not None:
        data_sub = np.array(data_sub, copy=True)
        data_sub[streak_mask] = 0.0

        # Re-measure the background with the trail excluded. The mask can
        # only be found on an already-background-subtracted image, so the
        # first pass necessarily measured the RMS with the trail still in
        # frame — and that RMS is both the detection threshold's scale and
        # the denominator of every source's SNR, so one satellite track
        # quietly desensitised the whole frame (audit 2026-08-18, finding
        # H12, which named the identical ordering in modules/subtraction.py;
        # the two keep hand-duplicated copies of this pre-pass).
        if streak_mask.any():
            bkg_masked = sep.Background(data, mask=streak_mask)
            if float(bkg_masked.globalrms) > 0:
                logger.debug(
                    "SEP extraction: re-measured background with %d streak "
                    "pixel(s) excluded — RMS %.3f -> %.3f  file=%s",
                    int(streak_mask.sum()), bkg.globalrms,
                    bkg_masked.globalrms, fits_filename,
                )
                bkg = bkg_masked
                data_sub = data - bkg
                data_sub[streak_mask] = 0.0

    # Extract sources using configurable thresholds
    # Higher thresh = fewer detections (more conservative)
    # Higher minarea = reject smaller artifacts
    objects = sep.extract(
        data_sub,
        thresh=config.SEP_DETECT_THRESH,
        err=bkg.globalrms,
        minarea=config.SEP_MIN_AREA,
        deblend_cont=0.005,
    )

    logger.info(
        "SEP extraction: %d raw objects (thresh=%.1fσ, minarea=%d)  file=%s",
        len(objects),
        config.SEP_DETECT_THRESH,
        config.SEP_MIN_AREA,
        fits_filename,
    )

    sources: list[dict[str, float]]
    if len(objects) > 0:
        coords = wcs.all_pix2world(
            np.column_stack([objects["x"], objects["y"]]), 0
        )

        # FWHM formula: 2 * sqrt(2 * ln(2) * mean_variance)
        # where mean_variance = (a^2 + b^2) / 2 (quadrature mean of axes)
        fwhm_px: np.ndarray = (
            2.0
            * np.sqrt(
                2.0
                * np.log(2.0)
                * (objects["a"] ** 2 + objects["b"] ** 2)
                / 2.0
            )
        )
        fwhm_arcsec: np.ndarray = fwhm_px * pixel_scale_arcsec

        # Clamp the minor axis at the pixel grid's own resolution limit,
        # not at an epsilon — see _MIN_SEMI_MINOR_PX above.
        safe_b: np.ndarray = np.where(
            objects["b"] > _MIN_SEMI_MINOR_PX, objects["b"], _MIN_SEMI_MINOR_PX
        )
        elongations: np.ndarray = objects["a"] / safe_b

        # SNR calculation using peak value over background RMS
        # This is more meaningful than flux-based SNR for star detection
        # peak = maximum pixel value in the source aperture (above background)
        # SNR = peak / bkg.globalrms
        snr: np.ndarray = objects["peak"] / bkg.globalrms

        # ---------------------------------------------------------
        # Saturation flag.
        #
        # The raw ADU value of each object's brightest pixel (sep's
        # xpeak/ypeak — xcpeak/ycpeak is the peak of the CONVOLVED image and
        # can sit beside a single saturated pixel), read from the
        # unsubtracted frame. sep's own "peak"
        # is background-SUBTRACTED, and adding the GLOBAL background back
        # misses saturated cores wherever the local sky is brighter than
        # average (moon, twilight gradient, a galaxy's disk) — those then
        # reached photometry and could anchor the zero point, although
        # aperture flux on a clipped PSF core is not a physically meaningful
        # measurement.
        # ---------------------------------------------------------
        raw_peak: np.ndarray = _raw_peak_adu(objects, data, bkg)
        saturated_mask: np.ndarray = raw_peak >= saturation_adu
        n_saturated = int(np.sum(saturated_mask))
        if n_saturated:
            logger.info(
                "Saturation check: %d/%d raw detection(s) at/above "
                "%.0f ADU  file=%s",
                n_saturated, len(objects), saturation_adu,
                fits_filename,
            )

        # ---------------------------------------------------------
        # Near-edge geometry flag — see config.EDGE_MARGIN_FRAC.
        #
        # Coma and other off-axis aberrations progressively distort a
        # star's PSF toward the edges/corners of a wide-field frame,
        # inflating its measured elongation for purely optical reasons —
        # not because it's moving or trailing. Flagged here, once,
        # geometrically from each detection's own pixel position (no WCS
        # needed — this is a purely detector-space property), so that
        # anomaly_detector.py can require stronger elongation evidence
        # before treating an edge source as a single-exposure trail (real
        # incident, 2026-08-07: 4 T_CrB frames produced 305 anomalies,
        # dominated by coma-elongated but otherwise ordinary corner stars
        # firing the SPACE_DEBRIS shortcut). Deliberately NO leading
        # underscore (unlike "_source_id"/"_filter" etc.) — mirrors
        # "saturated" below: it must survive api_client._to_wire_source()
        # and be persisted on source_observations, since a standalone
        # DETECT_ANOMALIES re-run (pipeline.py's _from_wire_source())
        # reconstructs sources purely from stored API data, with no
        # in-memory pixel position to recompute this from.
        # ---------------------------------------------------------
        margin_x = config.EDGE_MARGIN_FRAC * naxis1
        margin_y = config.EDGE_MARGIN_FRAC * naxis2
        near_edge_mask: np.ndarray = (
            (objects["x"] < margin_x)
            | (objects["x"] > naxis1 - margin_x)
            | (objects["y"] < margin_y)
            | (objects["y"] > naxis2 - margin_y)
        )

        # ---------------------------------------------------------
        # Star filtering criteria:
        # 1. Elongation < max (stars are round, trails/galaxies are elongated)
        # 2. FWHM in reasonable range (reject hot pixels and extended objects)
        # 3. SNR > min (reject faint noise detections)
        # 4. Positive flux (reject artifacts)
        #
        # When psf_fwhm_arcsec is provided from QC, BOTH FWHM bounds are
        # tightened around it:
        #   - upper bound -> psf_fwhm_arcsec * 1.5, to reject compact galaxies
        #     that are slightly broader than the stellar PSF but still pass
        #     the static STAR_FWHM_MAX_ARCSEC threshold.
        #   - lower bound -> psf_fwhm_arcsec / 1.5, to reject sources that are
        #     dramatically SHARPER than every real star in this same frame.
        #     A genuine point source's profile is set by the shared
        #     atmospheric/optical PSF, so it cannot be much narrower than
        #     what every other star in the frame actually measures.
        #     STAR_FWHM_MIN_PX alone is a static floor (default 1.2 px,
        #     just above a fully lit 2x2 block) that a hot/warm pixel cluster can sit
        #     comfortably above while still being far more compact than any
        #     real star here — this was observed 2026-08-06 on Vesta test
        #     frames, where sensor hot pixels around 2.6-3.0" FWHM sailed
        #     through the static floor even though this frame's own stars
        #     measured ~4.5" FWHM, and ended up posted as UNKNOWN anomalies.
        # ---------------------------------------------------------

        fwhm_max_arcsec = config.STAR_FWHM_MAX_ARCSEC
        # The static floor is in pixels (a hot pixel's footprint is set by the
        # grid, not the optics), converted here with the solved scale.
        fwhm_floor_arcsec = config.STAR_FWHM_MIN_PX * pixel_scale_arcsec
        fwhm_min_arcsec = fwhm_floor_arcsec
        if psf_fwhm_arcsec is not None and psf_fwhm_arcsec > 0:
            fwhm_max_arcsec = min(config.STAR_FWHM_MAX_ARCSEC, psf_fwhm_arcsec * 1.5)
            fwhm_min_arcsec = max(fwhm_floor_arcsec, psf_fwhm_arcsec / 1.5)

        # Count rejections per criterion for debugging
        mask_elongation = elongations < config.STAR_ELONGATION_MAX
        mask_fwhm_min = fwhm_arcsec >= fwhm_min_arcsec
        mask_fwhm_max = fwhm_arcsec <= fwhm_max_arcsec
        mask_snr = snr >= config.STAR_SNR_MIN
        mask_flux = objects["flux"] > 0

        star_mask = mask_elongation & mask_fwhm_min & mask_fwhm_max & mask_snr & mask_flux

        n_total = len(objects)
        n_stars = int(np.sum(star_mask))

        # Detailed rejection stats
        rej_elongation = int(np.sum(~mask_elongation))
        rej_fwhm_small = int(np.sum(~mask_fwhm_min))
        rej_fwhm_large = int(np.sum(~mask_fwhm_max))
        rej_snr = int(np.sum(~mask_snr))
        rej_flux = int(np.sum(~mask_flux))

        # Log SNR and FWHM ranges for tuning
        logger.info(
            "Source stats: SNR=[%.1f-%.1f], FWHM=[%.2f-%.2f]\", elong=[%.2f-%.2f]  file=%s",
            float(np.min(snr)), float(np.max(snr)),
            float(np.min(fwhm_arcsec)), float(np.max(fwhm_arcsec)),
            float(np.min(elongations)), float(np.max(elongations)),
            fits_filename,
        )

        logger.info(
            "Star filter: %d raw → %d stars | rejected: elongation=%d, fwhm_small=%d, "
            "fwhm_large=%d, low_snr=%d, neg_flux=%d  file=%s",
            n_total, n_stars, rej_elongation, rej_fwhm_small,
            rej_fwhm_large, rej_snr, rej_flux, fits_filename,
        )

        # Log filter thresholds for reference
        logger.info(
            "Filter thresholds: FWHM=[%.1f-%.1f]\"%s, elong<%.1f, SNR>%.1f  file=%s",
            fwhm_min_arcsec, fwhm_max_arcsec,
            " (PSF-based)" if psf_fwhm_arcsec is not None else "",
            config.STAR_ELONGATION_MAX, config.STAR_SNR_MIN, fits_filename,
        )

        sources = [
            {
                "ra":         float(coords[i, 0]),
                "dec":        float(coords[i, 1]),
                "flux":       float(objects["flux"][i]),
                "fwhm":       float(fwhm_arcsec[i]),
                "elongation": float(elongations[i]),
                "saturated":  bool(saturated_mask[i]),
                "near_edge":  bool(near_edge_mask[i]),
                "_x":         float(objects["x"][i]),  # 0-based pixel; not for the wire
                "_y":         float(objects["y"][i]),
            }
            for i in range(len(objects))
            if star_mask[i]
        ]

        # ----------------------------------------------------------
        # "sources_all" — loose filter for anomaly detection.
        #
        # The strict star_mask above intentionally rejects:
        #   - Bright saturated objects (large FWHM, e.g. asteroids)
        #   - Faint stars below STAR_SNR_MIN (useful for WCS correction)
        #   - Compact galaxies above the PSF-based FWHM limit
        #
        # sources_all keeps everything with:
        #   - FWHM >= fwhm_min_arcsec (same PSF-tightened floor as star_mask
        #     above — rejects single-pixel hot pixels, and, when a per-frame
        #     PSF estimate is available, multi-pixel hot/warm pixel clusters
        #     too, even when their measured FWHM clears the static
        #     STAR_FWHM_MIN_PX floor)
        #   - elongation < SOURCES_ALL_ELONGATION_MAX (rejects the
        #     degenerate a/b ratios a near-zero minor axis produces, and
        #     hairline cosmic-ray tracks, while still admitting the trailed
        #     detections anomaly_detector needs — see below)
        #   - positive flux
        #
        # Used by: catalog_matcher (more sources → better WCS correction),
        #          anomaly_detector (detects moving/transient objects),
        #          API post_sources (complete detection record).
        # Photometry calibration still uses `sources` (strict stars only).
        #
        # This bound used to be a hardcoded 5.0, which sat BELOW
        # SPACE_DEBRIS_EDGE_ELONGATION_MIN (6.0) — the deliberately raised
        # bar modules/anomaly_detector/ applies to a `near_edge` source,
        # where coma alone can already stretch an ordinary star past the
        # ordinary 3.0 threshold. A trailed source near the frame edge was
        # therefore cut here, at extraction time, and never reached the
        # classifier in any form: not as SPACE_DEBRIS, not even as UNKNOWN.
        # The edge branch was structurally unreachable (audit 2026-08-18,
        # finding C2). Since `sources_all` is the ONLY detection list
        # catalog_matcher and anomaly_detector ever see (pipeline.py's
        # step 6), there was no second chance anywhere downstream.
        # ----------------------------------------------------------
        if config.SOURCES_ALL_ELONGATION_MAX <= config.SPACE_DEBRIS_EDGE_ELONGATION_MIN:
            logger.warning(
                "SOURCES_ALL_ELONGATION_MAX=%.1f is not above "
                "SPACE_DEBRIS_EDGE_ELONGATION_MIN=%.1f — a trailed near-edge "
                "source is cut here before anomaly_detector can classify it, "
                "making the edge SPACE_DEBRIS branch unreachable  file=%s",
                config.SOURCES_ALL_ELONGATION_MAX,
                config.SPACE_DEBRIS_EDGE_ELONGATION_MIN,
                fits_filename,
            )

        mask_all = (
            mask_fwhm_min
            & (elongations < config.SOURCES_ALL_ELONGATION_MAX)
            & mask_flux
        )
        n_all = int(np.sum(mask_all))

        sources_all = [
            {
                "ra":         float(coords[i, 0]),
                "dec":        float(coords[i, 1]),
                "flux":       float(objects["flux"][i]),
                "fwhm":       float(fwhm_arcsec[i]),
                "elongation": float(elongations[i]),
                "saturated":  bool(saturated_mask[i]),
                "near_edge":  bool(near_edge_mask[i]),
                "_x":         float(objects["x"][i]),  # 0-based pixel; not for the wire
                "_y":         float(objects["y"][i]),
            }
            for i in range(len(objects))
            if mask_all[i]
        ]

        logger.info(
            "Astrometry complete: %d strict stars + %d total detections (sources_all)  file=%s",
            len(sources), n_all, fits_filename,
        )
    else:
        sources = []
        sources_all = []
        logger.info("Astrometry complete: 0 sources extracted  file=%s", fits_filename)

    # ----------------------------------------------------------
    # Put the masked streaks back, as detections of their own.
    #
    # The mask above exists to stop a trail from fragmenting into several
    # small round "stars" — a real problem, and it stays solved. But the two
    # thresholds behind it (elongation and a 30" length) cannot geometrically
    # tell a satellite or aircraft trail from a genuine fast NEO trailing
    # within a single exposure; both look exactly like that. So the pixels of
    # a real moving object were erased before sep.extract() ever ran, and
    # there is no second chance — the frame is not re-analysed from other
    # data (audit 2026-08-18, finding H16).
    #
    # One detection per streak, at the streak's own centroid, restores the
    # evidence without restoring the fragmentation: enough for the MPC cone
    # search to identify a known object there, and for the SPACE_DEBRIS
    # branch to classify an unknown one. They join sources_all only — a trail
    # is not a star and must never reach the photometric reference set — and
    # bypass its elongation ceiling, which exists to reject the degenerate
    # a/b of a near-zero minor axis, not a feature deliberately selected for
    # being elongated.
    if streak_features:
        sources_all.extend(
            _streak_sources(
                streak_features, wcs, pixel_scale_arcsec, naxis1, naxis2, bkg,
                saturation_adu=saturation_adu,
            )
        )
        logger.info(
            "Streak masking: re-emitted %d masked streak(s) as detection(s) "
            "so a genuine fast mover isn't erased  file=%s",
            len(streak_features), fits_filename,
        )

    return sources, sources_all


def _raw_peak_adu(objects: np.ndarray, data: np.ndarray, bkg) -> np.ndarray:
    """Raw pixel value at each object's peak pixel; peak + global sky if unavailable."""
    try:
        ys = np.clip(objects["ypeak"].astype(int), 0, data.shape[0] - 1)
        xs = np.clip(objects["xpeak"].astype(int), 0, data.shape[1] - 1)
        return data[ys, xs]
    except (KeyError, ValueError, IndexError):
        return objects["peak"] + bkg.globalback


def _local_background(bkg, back: np.ndarray | None, x: float, y: float) -> float:
    """
    The sky level of sep's background map *back* (``bkg.back()``, built once
    by the caller) at (x, y); the global level when there is no map.
    """
    try:
        if back is None:
            raise ValueError("no background map")
        yi = min(max(int(round(y)), 0), back.shape[0] - 1)
        xi = min(max(int(round(x)), 0), back.shape[1] - 1)
        return float(back[yi, xi])
    except Exception:
        return float(bkg.globalback)


def _streak_sources(
    features: list[dict],
    wcs,
    pixel_scale_arcsec: float,
    naxis1: int,
    naxis2: int,
    bkg,
    saturation_adu: float | None = None,
) -> list[dict[str, float]]:
    """
    Turn the coarse pre-pass's masked streaks into ordinary source dicts, one
    per streak, positioned at its own centroid.

    Shaped exactly like any other entry in `sources_all` so it flows through
    catalog matching, photometry and classification unchanged. `fwhm` uses the
    same Gaussian approximation over sep's second-moment axes as every other
    detection here, which for a streak is dominated by its length — that is
    the honest description of the feature, and nothing downstream treats
    `fwhm` as a stellar PSF for a source this elongated.
    """
    out: list[dict[str, float]] = []
    margin_x = config.EDGE_MARGIN_FRAC * naxis1
    margin_y = config.EDGE_MARGIN_FRAC * naxis2

    # The full-frame background map, built once rather than per streak.
    back: np.ndarray | None = None
    if features:
        try:
            back = bkg.back()
        except Exception:
            back = None

    for feature in features:
        try:
            coord = wcs.all_pix2world([[feature["x"], feature["y"]]], 0)[0]
            ra, dec = float(coord[0]), float(coord[1])
            if not (math.isfinite(ra) and math.isfinite(dec)):
                continue
        except Exception:
            continue

        fwhm_px = 2.0 * math.sqrt(
            2.0 * math.log(2.0) * (feature["a"] ** 2 + feature["b"] ** 2) / 2.0
        )
        out.append({
            "ra":         ra,
            "dec":        dec,
            "flux":       feature["flux"],
            "fwhm":       fwhm_px * pixel_scale_arcsec,
            "elongation": feature["elongation"],
            "saturated":  bool(
                feature["peak"] + _local_background(bkg, back, feature["x"], feature["y"])
                >= (config.SATURATION_ADU if saturation_adu is None else saturation_adu)
            ),
            "near_edge":  bool(
                feature["x"] < margin_x or feature["x"] > naxis1 - margin_x
                or feature["y"] < margin_y or feature["y"] > naxis2 - margin_y
            ),
            # Internal marker (stripped before the wire): this is a trail,
            # whose `fwhm` is really its length. modules/photometry.py must
            # not size a PSF aperture from it — see that module's skip.
            "_streak":    True,
        })

    return out
