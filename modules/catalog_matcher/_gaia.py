"""
modules/catalog_matcher/_gaia.py — Gaia DR3 querying and matching.

Gaia DR3 comes from the sources in `GAIA_SOURCES`, in order of preference
(`_sources.SourceRotation`, as for 2MASS and Pan-STARRS): `esa`, the ESA Gaia
archive through astroquery, and `ari`, the full copy of `gaiadr3.gaia_source`
at ARI Heidelberg's TAP service. Both give the same `source_id`, so a star's
history does not split by source. The ESA archive was offline for the DR4
release from 2026-11-25 to 2026-12-02, and about 2400 frames went without Gaia
(no zero point, every Gaia star a false UNKNOWN candidate).

Internal helpers only — not part of this package's public surface, except
`get_gaia_stars()` which is re-exported by `__init__.py`.
"""

from __future__ import annotations

import io
import logging
import math
import socket
import warnings

import httpx

import astropy.units as u
import numpy as np
from astropy.coordinates import SkyCoord
from astropy.io.votable import parse as parse_votable
from astropy.time import Time

import config


def _archive_timeout() -> float | None:
    """`GAIA_ARCHIVE_TIMEOUT_SEC` as a socket timeout; 0 or less = none (a 0 would mean non-blocking)."""
    timeout = config.GAIA_ARCHIVE_TIMEOUT_SEC
    return timeout if timeout > 0 else None


# Importing astroquery.gaia builds the shared client, and its constructor
# already asks the archive for status messages — before any hook below can
# be installed. Bound that request too, so a silent archive cannot hang the
# worker's start (astroquery catches the timeout and prints a notice).
# `_gaia_archive` takes `Gaia` from here, so this is the first import.
_previous_default_timeout = socket.getdefaulttimeout()
socket.setdefaulttimeout(_archive_timeout())
try:
    from astroquery.gaia import Gaia
finally:
    socket.setdefaulttimeout(_previous_default_timeout)

from . import _outcome
from ._cache import (
    _cache_fov_deg,
    _cache_get,
    _cache_position,
    _cache_radius_margin_deg,
    _cache_set,
)
from ._sources import GAIA_ARCHIVE_LABEL, SourceRotation, unique

logger = logging.getLogger(__name__)

# GAIA_SOURCES entries.
ESA = "esa"
ARI = "ari"
SOURCE_LABELS = {ESA: GAIA_ARCHIVE_LABEL, ARI: "ARI Heidelberg"}

_ARI_SYNC_URL = "https://gaia.ari.uni-heidelberg.de/tap/sync"
# Rows per ARI cone. M33 within 1.1° holds ~53 000 Gaia stars (6 s); the
# service's own hard limit is 10 million.
_ARI_ROW_LIMIT = 300_000
# The columns `_stars_from_table()` reads, by their gaia_source names.
_ARI_COLUMNS = (
    "source_id", "ra", "dec", "phot_g_mean_mag", "pmra", "pmdec", "ref_epoch",
    "bp_rp", "ruwe", "phot_variable_flag", "duplicated_source",
)

_rotation = SourceRotation()


def source_label(source: str) -> str:
    """A GAIA_SOURCES entry as the logs and the catalog health report name it."""
    return SOURCE_LABELS.get(source, source)

# ---------------------------------------------------------------------------
# Configure Gaia query limits
# Default ROW_LIMIT is 50, which is far too few for typical FITS frames
# with thousands of sources. Increase to 50000 to cover most use cases.
# ---------------------------------------------------------------------------
Gaia.ROW_LIMIT = 50000


def _bound_archive_sockets(client) -> bool:
    """
    Give every HTTP connection the Gaia archive client opens a socket timeout
    of `GAIA_ARCHIVE_TIMEOUT_SEC` (read when the connection is made, so a
    remote setting applies; 0 = none). astroquery's TAP client builds plain
    `http.client` connections with no timeout, so an archive that accepts a
    query and never answers holds the frame forever — a Pan-STARRS cone over
    M33 sat on an open socket for 30 h on 2026-11-04, and the worker's whole
    task with it. With the timeout the stall raises, the source counts as
    failed and the next one (or no catalog) takes over.

    The hook sits on astroquery internals; if they change, the client is left
    as it is and a warning says so (the test suite checks the installed
    version). Returns whether the timeout was installed.
    """
    try:
        handler = client._Tap__connHandler._TapConn__connectionHandler
        plain = handler.get_connection
        secure = handler.get_connection_secure
    except AttributeError:
        logger.warning(
            "Gaia archive: astroquery's connection internals changed — queries have no client-side "
            "timeout, a stalled archive can hold a frame indefinitely"
        )
        return False

    def _timed(conn):
        conn.timeout = _archive_timeout()
        return conn

    handler.get_connection = lambda **kwargs: _timed(plain(**kwargs))
    handler.get_connection_secure = lambda verbose=False: _timed(secure(verbose))
    return True


_bound_archive_sockets(Gaia)


def _finite_or_none(row, column: str) -> float | None:
    """
    Read one numeric column off an astropy table row, returning None when it
    is masked, missing, or not finite. Gaia leaves photometry columns empty
    for sources it has no solution for, and the masked-value warning those
    produce is noise here.
    """
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            value = float(row[column])
    except (TypeError, ValueError, KeyError):
        return None
    return value if math.isfinite(value) else None


class GaiaQueryFailed(RuntimeError):
    """A Gaia DR3 source answered, but not with a complete result."""


def _query_ari(ra: float, dec: float, radius_deg: float):
    """
    Gaia DR3 stars within the cone from ARI Heidelberg's synchronous TAP
    endpoint, as an astropy Table. Raises on any transport or server error,
    on an error VOTable, and on an answer cut at `_ARI_ROW_LIMIT`: a partial
    catalog cached as complete would make every missing star a false
    UNKNOWN. Socket timeouts are `GAIA_ARCHIVE_TIMEOUT_SEC`, as for ESA.
    """
    query = (
        f"SELECT {', '.join(_ARI_COLUMNS)} FROM gaiadr3.gaia_source "
        f"WHERE 1=CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', {ra:.6f}, {dec:.6f}, {radius_deg:.6f}))"
    )
    response = httpx.post(
        _ARI_SYNC_URL,
        data={
            "REQUEST": "doQuery",
            "LANG": "ADQL",
            "FORMAT": "votable",
            "MAXREC": str(_ARI_ROW_LIMIT),
            "QUERY": query,
        },
        timeout=httpx.Timeout(_archive_timeout()),
    )
    response.raise_for_status()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        votable = parse_votable(io.BytesIO(response.content))
    statuses = [
        str(info.value).upper()
        for resource in votable.resources
        for info in resource.infos
        if info.name == "QUERY_STATUS"
    ]
    if "ERROR" in statuses:
        raise GaiaQueryFailed("ARI Heidelberg reported a query error")
    if "OVERFLOW" in statuses:
        raise GaiaQueryFailed(f"more than {_ARI_ROW_LIMIT} rows within {radius_deg:.2f}° — answer would be partial")
    table = votable.get_first_table().to_table(use_names_over_ids=True)
    if len(table) >= _ARI_ROW_LIMIT:
        raise GaiaQueryFailed(f"more than {_ARI_ROW_LIMIT} rows within {radius_deg:.2f}° — answer would be partial")
    return table


def _query_esa(coord: SkyCoord, radius) -> object:
    """Gaia DR3 stars within the cone from the ESA archive (astroquery), as an astropy Table."""
    return Gaia.cone_search(coord, radius=radius).get_results()


def _query_gaia(ra_center: float, dec_center: float, fov_deg: float) -> list[dict]:
    """
    Query Gaia DR3 for all stars within fov_deg/2 of the frame centre.

    Returns a list of dicts with keys: ra, dec, source_id, phot_g_mean_mag,
    pmra, pmdec, ref_epoch, bp_rp, ruwe, variable, duplicated (see
    `_stars_from_table()`).

    The sources in `GAIA_SOURCES` are asked in turn until one answers (see
    the module docstring). Returns [] when none does, so the pipeline can
    continue with partial results; that answer is not cached.
    """
    # Query around the TILE the cache key rounds to, with the tile's own
    # half-diagonal added to the radius — not around this frame's exact
    # centre. A key covers a 0.1 deg tile, so a later frame sharing it can sit
    # up to a tile diagonal away, and a circle drawn around THIS frame need
    # not contain that one's edge region at all (audit 2026-08-18, finding
    # M5). See _cache._cache_position().
    key_ra, key_dec = _cache_position(ra_center, dec_center)
    # The FOV is bucketed UPWARD to the same 0.1 deg resolution, and the query
    # below uses the bucket rather than this frame's exact FOV — otherwise the
    # cached cone is not a function of the key it is stored under, and a
    # narrower frame filling the bucket first leaves a wider one's edge
    # unqueried. See _cache._cache_fov_deg().
    key_fov = _cache_fov_deg(fov_deg)
    cache_key = f"gaia:{key_ra:.1f}:{key_dec:.1f}:{key_fov:.1f}"
    cached = _cache_get(cache_key)
    if cached is not None:
        _outcome.record("Gaia DR3", _outcome.OK)
        return cached  # type: ignore[return-value]

    sources = unique(config.GAIA_SOURCES)
    if not sources:
        # GAIA_SOURCES empty: Gaia matching is off. Not cached — the tile key
        # is shared with a configuration that has sources.
        _outcome.record("Gaia DR3", _outcome.DISABLED)
        return []

    coord = SkyCoord(ra=key_ra * u.deg, dec=key_dec * u.deg)
    # Use sqrt(2)/2 × fov_deg to cover the full field diagonal.
    # fov_deg is the larger dimension; for any aspect ratio the half-diagonal
    # is at most fov_deg × sqrt(2)/2, so this radius covers all corners.
    radius_deg = (key_fov * math.sqrt(2) / 2.0) + _cache_radius_margin_deg()

    def ask(source: str) -> list[dict]:
        if source == ARI:
            table = _query_ari(key_ra, key_dec, radius_deg)
        elif source == ESA:
            table = _query_esa(coord, radius_deg * u.deg)
        else:
            raise GaiaQueryFailed(f"unknown GAIA_SOURCES entry {source!r} (expected esa or ari)")
        # A source answering without the basic columns (a maintenance page
        # parsed into a table, a changed schema) has not answered.
        missing = [c for c in ("source_id", "ra", "dec", "phot_g_mean_mag") if c not in table.colnames]
        if missing:
            raise GaiaQueryFailed(f"answer lacks column(s) {', '.join(missing)}")
        return _stars_from_table(table)

    answer = _rotation.first_answering(
        sources, ask,
        cooldown_sec=config.CATALOG_SOURCE_COOLDOWN_SEC,
        catalog="Gaia DR3",
        where=f"ra={ra_center:.3f} dec={dec_center:.3f}",
        label=source_label,
    )
    if answer is None:
        _outcome.record("Gaia DR3", _outcome.FAILED)
        return []
    source, stars = answer
    _cache_set(cache_key, stars)
    _outcome.record("Gaia DR3", _outcome.OK)
    logger.debug(
        "Gaia DR3 query returned %d stars from %s for ra=%.3f dec=%.3f",
        len(stars), source_label(source), ra_center, dec_center,
    )
    return stars


def _stars_from_table(table) -> list[dict]:
    """
    Gaia DR3 rows (an astropy Table from either source) → star dicts.

    pmra/pmdec/ref_epoch are proper motion in RA*cos(dec) and Dec (mas/yr)
    and the epoch (Julian year, J2016.0 for Gaia DR3) those positions/motions
    are referenced to — needed by _propagate_to_epoch() below (for matching
    and the WCS-offset accumulator) and by modules/forced_photometry.py, to
    propagate a star's position forward to the actual observation epoch
    before matching or projecting it to a pixel (a star can move several
    arcsec between Gaia's DR3 epoch and "now" for high proper-motion
    objects). pmra/pmdec/ref_epoch fall back to None/None/2016.0 if a row is
    missing them (e.g. Gaia has no astrometric solution for that source) or
    the source returns a narrower column set — callers must treat a None
    pmra/pmdec as "no proper-motion correction available", not as zero
    motion.
    """
    has_pmra      = "pmra"      in table.colnames
    has_pmdec     = "pmdec"     in table.colnames
    has_ref_epoch = "ref_epoch" in table.colnames
    has_bp_rp     = "bp_rp"     in table.colnames
    has_bp        = "phot_bp_mean_mag" in table.colnames
    has_rp        = "phot_rp_mean_mag" in table.colnames
    has_ruwe      = "ruwe"      in table.colnames
    has_var       = "phot_variable_flag" in table.colnames
    has_dup       = "duplicated_source"  in table.colnames

    stars: list[dict] = []
    for row in table:
        mag = row["phot_g_mean_mag"]
        # Skip rows with masked or NaN magnitude — they can't be used for matching
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", UserWarning)
                mag_float = float(mag)
            if not math.isfinite(mag_float):
                continue
        except (TypeError, ValueError):
            continue

        pmra: float | None = None
        pmdec: float | None = None
        if has_pmra and has_pmdec:
            try:
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", UserWarning)
                    pmra_val  = float(row["pmra"])
                    pmdec_val = float(row["pmdec"])
                if math.isfinite(pmra_val) and math.isfinite(pmdec_val):
                    pmra, pmdec = pmra_val, pmdec_val
            except (TypeError, ValueError):
                pass

        ref_epoch = 2016.0  # Gaia DR3 reference epoch (J2016.0)
        if has_ref_epoch:
            try:
                ref_epoch = float(row["ref_epoch"])
            except (TypeError, ValueError):
                pass

        # BP-RP colour, for modules/photometry.py's colour term. Gaia
        # publishes it directly, but not every astroquery version returns
        # the precomputed column, so it is recomputed from the two band
        # magnitudes when only those are present. A star with no BP or RP
        # photometry (faint, or blended in the low-resolution prism)
        # simply has no colour and is excluded from the colour fit.
        bp_rp: float | None = None
        if has_bp_rp:
            bp_rp = _finite_or_none(row, "bp_rp")
        elif has_bp and has_rp:
            bp = _finite_or_none(row, "phot_bp_mean_mag")
            rp = _finite_or_none(row, "phot_rp_mean_mag")
            if bp is not None and rp is not None:
                bp_rp = bp - rp

        # Data-quality flags, for modules/photometry.py's zero-point
        # reference screening. A star Gaia itself calls variable, or one
        # whose astrometric solution is poor (high RUWE — usually an
        # unresolved binary or a blend), is exactly what must not anchor
        # a photometric calibration. None means "the catalog didn't say",
        # which is treated as acceptable rather than as a failure.
        ruwe = _finite_or_none(row, "ruwe") if has_ruwe else None
        variable: bool | None = None
        if has_var:
            try:
                variable = str(row["phot_variable_flag"]).strip().upper() == "VARIABLE"
            except (TypeError, ValueError):
                variable = None
        duplicated: bool | None = None
        if has_dup:
            try:
                duplicated = bool(row["duplicated_source"])
            except (TypeError, ValueError):
                duplicated = None

        stars.append({
            "ra":              float(row["ra"]),
            "dec":             float(row["dec"]),
            "source_id":       str(row["source_id"]),
            "phot_g_mean_mag": mag_float,
            "pmra":            pmra,
            "pmdec":           pmdec,
            "ref_epoch":       ref_epoch,
            "bp_rp":           bp_rp,
            "ruwe":            ruwe,
            "variable":        variable,
            "duplicated":      duplicated,
        })
    return stars


def _propagate_to_epoch(gaia_stars: list[dict], obs_time: str | None) -> list[dict]:
    """
    Return a copy of `gaia_stars` whose ra/dec have been proper-motion
    propagated from each star's own Gaia `ref_epoch` (J2016.0 for DR3) to the
    frame's observation epoch.

    Gaia DR3's positions are a decade old by now, and a high-proper-motion
    star (hundreds of mas/yr) has drifted several arcsec since — comparable to
    MATCH_CONE_ARCSEC itself. Left uncorrected, such a star simply fails to
    match at the Gaia stage, ends up `catalog_name=None`, satisfies the
    anomaly detector's "shifted" condition, and is reported MOVING_UNKNOWN;
    it also votes for a wrong (dRA, dDec) in the WCS-offset accumulator,
    degrading the correction applied to every other source in the frame
    (audit 2026-08-18, finding H1).

    The star dicts are copied rather than mutated: `_query_gaia()` hands back
    the cached list itself, and the same sky region is routinely re-used by
    frames from other epochs within the cache's TTL — propagating in place
    would write one frame's epoch into every later frame's catalog.

    A star with no astrometric proper-motion solution (`pmra`/`pmdec` None)
    keeps its catalog position, as does every star when `obs_time` is missing
    or unparseable — in both cases this function degrades to exactly the
    previous, uncorrected behaviour rather than failing the stage.

    The per-star formula is a hand-duplicated copy of
    `modules/forced_photometry.py`'s `_propagate_gaia_position()` (which
    applies the same correction to its own pixel projection), kept in sync by
    hand — the same convention this codebase already uses for the streak-mask
    and gain-resolution helpers.
    """
    if not gaia_stars:
        return gaia_stars

    obs_jyear = _obs_jyear(obs_time)
    if obs_jyear is None:
        return gaia_stars

    propagated: list[dict] = []
    n_corrected = 0
    max_shift_arcsec = 0.0

    for star in gaia_stars:
        ra = float(star["ra"])
        dec = float(star["dec"])
        pmra = star.get("pmra")
        pmdec = star.get("pmdec")

        if pmra is None or pmdec is None:
            propagated.append(star)
            continue

        dt_years = obs_jyear - float(star.get("ref_epoch") or 2016.0)
        cos_dec = math.cos(math.radians(dec))
        if dt_years == 0.0 or abs(cos_dec) < 1e-9:
            # At the pole the cos(dec) division blows up; a zero baseline has
            # nothing to correct. Either way the catalog position stands.
            propagated.append(star)
            continue

        # pmra is Gaia's mu_alpha* — already multiplied by cos(dec) — so
        # dividing it back out recovers the true angular RA offset. Parallax
        # and perspective acceleration are ignored: this is about landing
        # inside a 5" matching cone, not precision astrometry.
        d_ra_deg = (pmra / 1000.0 / 3600.0) * dt_years / cos_dec
        d_dec_deg = (pmdec / 1000.0 / 3600.0) * dt_years

        shifted = dict(star)
        shifted["ra"] = ra + d_ra_deg
        shifted["dec"] = dec + d_dec_deg
        propagated.append(shifted)

        n_corrected += 1
        shift_arcsec = math.hypot(d_ra_deg * cos_dec, d_dec_deg) * 3600.0
        max_shift_arcsec = max(max_shift_arcsec, shift_arcsec)

    logger.debug(
        "Gaia proper motion: %d/%d stars propagated to J%.2f (largest shift %.2f\")",
        n_corrected, len(gaia_stars), obs_jyear, max_shift_arcsec,
    )
    return propagated


def _obs_jyear(obs_time: str | None) -> float | None:
    """
    Convert an ISO 8601 observation timestamp to a Julian year, or None when
    it is missing/unparseable — in which case the caller keeps Gaia's own
    catalog epoch rather than guessing one.
    """
    if not obs_time:
        return None
    try:
        return float(Time(str(obs_time)).jyear)
    except Exception as exc:  # astropy raises a variety of parse errors
        logger.debug("Could not parse obs_time %r as a Julian year: %s", obs_time, exc)
        return None


def _match_gaia(sources: list[dict], gaia_stars: list[dict]) -> None:
    """
    Mutate sources in-place: set catalog fields for unmatched sources within
    MATCH_CONE_ARCSEC of a Gaia DR3 star.

    Called after _compute_wcs_offset() has already been applied to source
    coordinates, so no offset correction is needed here — just matching.
    Only assigns catalog fields to sources not already matched by Simbad.
    """
    if not gaia_stars:
        return

    source_coords = SkyCoord(
        ra=[s["ra"] for s in sources] * u.deg,
        dec=[s["dec"] for s in sources] * u.deg,
    )
    gaia_coords = SkyCoord(
        ra=[g["ra"] for g in gaia_stars] * u.deg,
        dec=[g["dec"] for g in gaia_stars] * u.deg,
    )

    idx, sep2d, _ = source_coords.match_to_catalog_sky(gaia_coords)
    sep_arcsec = sep2d.to(u.arcsec).value

    within_5  = int(np.sum(sep_arcsec <= 5.0))
    within_10 = int(np.sum(sep_arcsec <= 10.0))
    median_sep = float(np.median(sep_arcsec)) if len(sep_arcsec) > 0 else 0.0

    logger.info(
        "Gaia match (corrected): median=%.2f\" within 5\"=%d, 10\"=%d (threshold=%.1f\")",
        median_sep, within_5, within_10, config.MATCH_CONE_ARCSEC,
    )

    threshold = config.MATCH_CONE_ARCSEC * u.arcsec
    for i, source in enumerate(sources):
        if source["catalog_name"] is None and sep2d[i] < threshold:
            matched = gaia_stars[idx[i]]
            source["catalog_name"] = "Gaia DR3"
            source["catalog_id"]   = matched["source_id"]
            source["catalog_mag"]  = matched["phot_g_mean_mag"]
            source["object_type"]  = "STAR"
            # Gaia BP-RP, for modules/photometry.py's colour term. Leading
            # underscore: it is pipeline-internal, with no column on the API
            # side, so api_client's _to_wire_source() strips it — same
            # convention as "_from_subtraction"/"_source_id".
            source["_catalog_color"] = matched.get("bp_rp")
            # Gaia's own view of this star's reliability, for
            # modules/photometry.py's zero-point reference screening. Same
            # leading-underscore, pipeline-internal convention as the colour
            # above — the API has no column for any of it.
            source["_catalog_flags"] = {
                "ruwe":       matched.get("ruwe"),
                "variable":   matched.get("variable"),
                "duplicated": matched.get("duplicated"),
            }


def _attach_gaia_color(sources: list[dict], gaia_stars: list[dict]) -> int:
    """
    Give every source already claimed by a NON-Gaia stellar catalog the Gaia
    G magnitude (`_gaia_mag`), BP-RP colour and quality flags of the Gaia star
    at its position, when there is one within MATCH_CONE_ARCSEC. Returns how
    many were enriched.

    `_gaia_mag` makes such a star a zero-point reference in
    modules/photometry.py. References used to be only sources whose
    catalog_name was "Gaia DR3", and Simbad — which runs first — claims most
    bright stars in a field around a well-known galaxy: on the NGC 7331 run
    (2026-09-23) the median zero point rested on 3 references, 63 frames had
    fewer than 3 and went uncalibrated, and one frame calibrated off 4 stars
    (zero_point_err 0.28) put every star in it 0.4 mag too bright — 25
    VARIABLE_STAR alerts from a single epoch.

    The colour term in modules/photometry.py is applied per source from
    `_catalog_color`, which only _match_gaia() set — so a star Simbad claimed
    first (Simbad runs first, for its object types) was calibrated WITHOUT
    the colour correction while the very same star, recovered on another
    night under its Gaia identity by forced photometry, was calibrated WITH
    it. For a red star that is ~0.8 mag between epochs, and the light-curve
    detector reported it as variability (2026-09-22 IC3322A test run: a PM*
    star, 14.79 mag under Simbad vs 13.89 under Gaia DR3 for the same flux).
    The catalog that names a source must not decide how its magnitude is
    calibrated.

    Never overwrites a colour a source already carries, and never touches an
    unmatched source (Gaia would have claimed it) or an MPC object (a moving
    body has no catalogued colour; this runs before the MPC stage anyway).
    """
    if not gaia_stars:
        return 0

    todo = [
        i for i, s in enumerate(sources)
        if s.get("catalog_name") not in (None, "Gaia DR3", "MPC")
        and (s.get("_catalog_color") is None or s.get("_gaia_mag") is None)
    ]
    if not todo:
        return 0

    source_coords = SkyCoord(
        ra=[sources[i]["ra"] for i in todo] * u.deg,
        dec=[sources[i]["dec"] for i in todo] * u.deg,
    )
    gaia_coords = SkyCoord(
        ra=[g["ra"] for g in gaia_stars] * u.deg,
        dec=[g["dec"] for g in gaia_stars] * u.deg,
    )
    idx, sep2d, _ = source_coords.match_to_catalog_sky(gaia_coords)
    threshold = config.MATCH_CONE_ARCSEC * u.arcsec

    n = 0
    for k, i in enumerate(todo):
        if sep2d[k] >= threshold:
            continue
        matched = gaia_stars[idx[k]]
        g_mag = matched.get("phot_g_mean_mag")
        color = matched.get("bp_rp")
        if g_mag is None and color is None:
            continue
        if g_mag is not None:
            sources[i]["_gaia_mag"] = g_mag
        if color is not None and sources[i].get("_catalog_color") is None:
            sources[i]["_catalog_color"] = color
        sources[i].setdefault("_catalog_flags", {
            "ruwe":       matched.get("ruwe"),
            "variable":   matched.get("variable"),
            "duplicated": matched.get("duplicated"),
        })
        n += 1
    if n:
        logger.info(
            "Gaia magnitude/colour attached to %d source(s) claimed by another "
            "catalog: they serve as zero-point references, and their colour term "
            "matches the same stars' Gaia-identity epochs",
            n,
        )
    return n


# ---------------------------------------------------------------------------
# Public accessor for the already-fetched, region-wide Gaia field list
#
# modules/forced_photometry.py's reverse-matching pass needs
# the exact same Gaia DR3 field list _match.match() already queried for
# forward matching — measuring flux at a catalog star's predicted pixel
# position is only worth doing for a star this frame's footprint actually
# covers. Rather than threading that data out through match()'s return value
# (which would change its signature and the shape every existing
# caller/test relies on), this thin wrapper just calls the same private,
# cached _query_gaia() again: for the same (ra_center, dec_center, fov_deg)
# key, this is a cache hit against the in-process dict match() itself just
# populated a moment earlier in the same frame's processing — no new network
# round trip. A cache miss (e.g. this is called well after match(), or from
# a context that never called match() at all) simply re-queries Gaia
# directly, which is still correct, just not free.
# ---------------------------------------------------------------------------

def get_gaia_stars(ra_center: float, dec_center: float, fov_deg: float) -> list[dict]:
    """
    Return the same Gaia DR3 field list match() uses for WCS-offset correction / matching.

    Positions are the raw catalog ones, at Gaia's own ref_epoch — deliberately
    NOT run through _propagate_to_epoch() the way match() runs them, because
    modules/forced_photometry.py (this accessor's only caller) applies its own
    identical proper-motion correction before projecting a star to a pixel.
    Propagating here as well would apply the shift twice.
    """
    return _query_gaia(ra_center, dec_center, fov_deg)
