"""
pipeline.py — Composable pipeline stages for processing FITS frames.

Split into three independently callable stages (see CLAUDE.md's job-queue
section for the pipeline-side design this backs):

    await pipeline.analyze_frame(fits_path)                           -> dict | None
    await pipeline.detect_anomalies_for_frame_data(...)                -> list[dict]
    await pipeline.detect_anomalies_for_frame_id(frame_id)             -> list[dict]
    await pipeline.generate_charts_for_anomalies(sources, anomalies)   -> dict
    await pipeline.generate_charts_for_source_ids(...)                 -> dict
    await pipeline.run(fits_path)                                     -> None
    await pipeline.preview_catalog_match(fits_path, task_id, item_id)  -> dict
    pipeline.move_archived_file_to_rejected(filename, object_name)     -> str | None

`analyze_frame()` is "Module 1": header extraction, normalization, QC,
astrometry, subtraction, catalog matching, photometry, POST /frames +
POST /frames/{id}/sources, and the archive move — everything that needs the
FITS file itself on local disk. It ends there: the archive move happens
immediately after posting sources, NOT after anomaly detection as an
earlier, monolithic revision of this file did. Anomaly detection never
touches pixels or the local file at all, so gating the archive move behind
it only delayed archiving for no benefit, and would have blocked decoupling
Module 2 into a task that might run much later, well after this file is
long gone from FITS_INCOMING (see observatory-api's GET /frames/{id} and
GET /frames/{id}/sources, which is exactly what Module 2 needs instead).

`detect_anomalies_for_frame_data()` / `detect_anomalies_for_frame_id()` are
"Module 2". The first operates on an in-memory `sources` list — used right
after `analyze_frame()`, in the same process, by `run()` below. The second
reconstructs that same input purely from the API for a standalone task
processing an already-analyzed frame — e.g. re-running anomaly detection
under a fixed/changed classifier without re-running astrometry/photometry.
Neither touches local FITS files.

`generate_charts_for_anomalies()` / `generate_charts_for_source_ids()` are
"Module 3" — thin wrappers around modules/finder_chart.py's batching. The
`_source_ids` variant is what a standalone GENERATE_CHARTS task uses; the
`_anomalies` variant additionally knows how to derive each source's display
designation (MPC designation, or catalog_id as a fallback) from an in-memory
`sources` list, the way `run()` needs.

`run(fits_path)` composes all three for the single-frame case. watcher.py no
longer calls this on the live ingestion path — it submits batched ANALYZE
tasks instead (see watcher.py's own docstring) — so in practice `run()` is
now mainly a convenience composition for tests and any ad hoc single-file
invocation; worker.py is the actual task consumer for the three stages
above, dispatching each item to `analyze_frame()` /
`detect_anomalies_for_frame_id()` / `generate_charts_for_source_ids()`
directly rather than through `run()`.

`preview_catalog_match()` is a fourth, separate stage — a diagnostic tool
(backing the `PREVIEW_CATALOG_MATCH` task type), not part of the
ANALYZE/DETECT_ANOMALIES/GENERATE_CHARTS production path. It never moves/
archives its input file, and its only API call is uploading the rendered
chart (`POST /tasks/{task_id}/items/{item_id}/chart`) — no frame or source
is ever registered. See modules/catalog_preview.py for what it actually
renders; nothing from this stage is kept locally, on disk, after it returns.

`move_archived_file_to_rejected()` backs the `DELETE_FRAME` task type (see
worker.py's `_run_delete_frame_task()`) — the operator-initiated deletion
flow. It only relocates the file (FITS_ARCHIVE/... -> FITS_REJECTED/{object}/,
never deletes it); observatory-api performs the actual DB-side cascade
delete once the move is reported done.
"""

from __future__ import annotations

import logging
import math
import os
import re
import shutil
import tempfile

import config
from modules import archive_layout, cfa, fits_header, qc

# ---------------------------------------------------------------------------
# Optional modules — each wrapped in try/except ImportError so that the
# pipeline continues to run even when a module is not yet implemented.
# ---------------------------------------------------------------------------

try:
    from modules import astrometry
except ImportError:
    astrometry = None  # type: ignore[assignment]

try:
    from modules import catalog_preview
except ImportError:
    catalog_preview = None  # type: ignore[assignment]

try:
    from modules import photometry
except ImportError:
    photometry = None  # type: ignore[assignment]

try:
    from modules import catalog_matcher
except ImportError:
    catalog_matcher = None  # type: ignore[assignment]

try:
    from modules import anomaly_detector
    # Bound here, not looked up on the module at `except` time: tests replace
    # `anomaly_detector` with a mock, whose attributes are not exceptions.
    from modules.anomaly_detector import HistoryUnavailable
except ImportError:
    anomaly_detector = None  # type: ignore[assignment]

    class HistoryUnavailable(Exception):  # type: ignore[no-redef]
        """Placeholder — never raised without the anomaly detector."""

try:
    from modules import normalizer
except ImportError:
    normalizer = None  # type: ignore[assignment]

try:
    from modules import subtraction
except ImportError:
    subtraction = None  # type: ignore[assignment]

try:
    from modules import forced_photometry
except ImportError:
    forced_photometry = None  # type: ignore[assignment]

try:
    from modules import finder_chart
except ImportError:
    finder_chart = None  # type: ignore[assignment]

try:
    import api_client
except ImportError:
    api_client = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)


def _cleanup_empty_incoming_parents(moved_path: str) -> None:
    """
    Remove empty parent directories between *moved_path* and FITS_INCOMING.

    After a file is moved out of the incoming tree (archived or rejected),
    this walks upward from the file's former parent directory, removing each
    directory that is now empty, stopping at (and never removing)
    FITS_INCOMING itself.  Handles the case where FITS files were placed
    inside subdirectories of FITS_INCOMING (e.g. ``incoming/m31/``).

    Best-effort: any ``OSError`` (directory not empty because another file
    landed there in the meantime, permission issue, already gone) is silently
    ignored — the directory will simply stay until the next cleanup
    opportunity.
    """
    incoming_real = os.path.realpath(config.FITS_INCOMING)
    parent = os.path.dirname(moved_path)

    while True:
        parent_real = os.path.realpath(parent)
        # Never remove FITS_INCOMING itself, and stop if we've walked past it.
        if parent_real == incoming_real or not parent_real.startswith(incoming_real + os.sep):
            break
        try:
            os.rmdir(parent)  # only succeeds if empty
            logger.debug("Removed empty incoming subdirectory: %s", parent)
        except OSError:
            break  # not empty or already gone — stop climbing
        parent = os.path.dirname(parent)


# ---------------------------------------------------------------------------
# Stage 1 — analyze a single FITS file (Module 1)
# ---------------------------------------------------------------------------


async def _queue_recovery_task(
    task_type: str,
    item: dict,
    attempt: int,
    reason: str,
    extra: dict,
) -> bool:
    """
    Put a frame's unfinished work back on the task queue after its science
    payload could not be posted.

    The frame record itself survives an API outage — `POST /frames` has
    already succeeded and the file is archived — but once the 3-attempt retry
    on `POST /sources` or `POST /anomalies` is exhausted, that run's entire
    source or anomaly list is gone, with no re-post, no "needs re-analysis"
    flag, and nothing afterwards to show anything is missing. That sits badly
    with the stated rule "do not lose the frame": the frame is not what was
    lost (audit 2026-08-18, finding H19).

    Both endpoints this recovers are idempotent by design — `POST /frames`
    upserts on `filename` and returns the same id, `POST /sources` reconciles
    on `(frame_id, source_id)` (docs/API.md §1, §2) — so re-running the work
    produces no duplicates.

    `attempt` is carried in the queued item's own `payload` and bounded by
    `API_RECOVERY_MAX_ATTEMPTS`, because not every failure is transient: the
    retry decorator deliberately does not retry a 4xx, and a frame that fails
    that way would otherwise re-queue itself forever.

    Best-effort in the most literal sense — if the API is down hard enough to
    lose the payload it is probably down hard enough to refuse the task too.
    That case logs the exact item at ERROR so an operator can submit it by
    hand, which is the same recovery that existed before, only now with the
    frame named.

    Returns whether a recovery task was queued. A DETECT_ANOMALIES caller
    fails its item when it was not: reporting DONE for a frame whose
    detection never ran hides it from the operator (real incident,
    2026-11-05 — the recovery task's own POST hit the same 500 burst).
    """
    if api_client is None or config.API_RECOVERY_MAX_ATTEMPTS <= 0:
        return False

    if attempt >= config.API_RECOVERY_MAX_ATTEMPTS:
        logger.error(
            "%s — giving up after %d recovery attempt(s); this frame's payload "
            "is not in the API. Re-queue by hand: POST /tasks {\"type\": \"%s\", "
            "\"items\": [%s]}",
            reason, attempt, task_type, item,
            extra=extra,
        )
        return False

    queued_item = dict(item)
    payload = dict(queued_item.get("payload") or {})
    payload["recovery_attempt"] = attempt + 1
    queued_item["payload"] = payload

    try:
        task = await api_client.create_task(task_type, items=[queued_item])
    except Exception as exc:
        task = None
        logger.debug("Recovery task creation raised: %s", exc, extra=extra)

    if task is None:
        logger.error(
            "%s — and the recovery %s task could not be created either. "
            "Re-queue by hand: POST /tasks {\"type\": \"%s\", \"items\": [%s]}",
            reason, task_type, task_type, queued_item,
            extra=extra,
        )
        return False

    logger.warning(
        "%s — queued a %s task (id=%s, attempt %d/%d) to redo it",
        reason, task_type, task.get("id"), attempt + 1,
        config.API_RECOVERY_MAX_ATTEMPTS,
        extra=extra,
    )
    return True


class CatalogUnavailable(Exception):
    """
    A catalog the worker waits for (config.CATALOG_OUTAGE_WAIT_FOR) did not
    answer while this frame was matched. Raised by analyze_frame() with
    `wait_for_catalogs=True` before anything is registered, archived or
    moved — the frame is analysed again once the catalog answers.
    """

    def __init__(self, catalogs: list[str]) -> None:
        self.catalogs = list(catalogs)
        super().__init__(f"catalog(s) not answering: {', '.join(self.catalogs)}")


async def analyze_frame(
    fits_path: str,
    recovery_attempt: int = 0,
    *,
    wait_for_catalogs: bool = False,
) -> dict | None:
    """
    Process a single FITS file through header extraction, QC, astrometry,
    subtraction, catalog matching, photometry, forced photometry, and
    register it (+ its sources) with the API. Archives the file before
    returning.

    Steps:
        0. Refuse colour cubes and stacks; reduce a Bayer-mosaic
           (one-shot-colour) frame to mono, keeping the colour original in
           FITS_RAW_ARCHIVE
        1. Extract FITS headers
        2. Quality control — a rejection skips steps 3-5.6 (nothing to
           detect sources against) but no longer stops the frame from being
           registered (steps 6-8 below still run)
        3. Astrometry (optional)
        4. Catalog matching (optional) — enriches sources with Gaia/Simbad/MPC IDs
        5. Photometry (optional) — uses Gaia DR3 matches for zero-point calibration
        5.6. Forced photometry / reverse matching (optional) — measures flux at
             every catalog/MPC position not already caught by blind detection
        6. POST frame to API — raises on failure
        7. POST sources to API
        8. Move file to archive

    Parameters
    ----------
    fits_path:
        Absolute path to the incoming FITS file. A bare basename (no
        directory component) is treated as a reference to an
        already-archived frame and resolved against FITS_ARCHIVE first —
        see `_resolve_bare_filename()` below.
    recovery_attempt:
        How many times this frame has already been re-queued after a failed
        `POST /sources` — carried in the task item's own payload and read back
        by `worker.py`. Bounds the re-queue loop; see
        `_queue_recovery_task()`.
    wait_for_catalogs:
        Raise CatalogUnavailable instead of going on DEGRADED when a catalog of
        config.CATALOG_OUTAGE_WAIT_FOR did not answer — the worker's ANALYZE
        items, which wait for it. Off by default (pipeline.run(), tests).

    Returns
    -------
    dict | None
        `None` if processing stopped early — a file that is not a single
        exposure (a colour cube or a capture-software stack, moved to
        FITS_REJECTED unanalysed), a Dark/Flat/Bias calibration
        frame (archived with no analysis), or no `api_client` configured.
        `POST /frames` failing raises RuntimeError instead — the frame was
        analysed but not registered, which is not "nothing to do" (the
        worker reports None as DONE). A QC rejection is **not** one of
        these cases anymore: the frame is still registered (with its QC
        metrics and a non-"OK" `quality_flag`) and the file is still
        archived — just with astrometry/subtraction/catalog matching/
        photometry/forced photometry all skipped, so `sources` comes back
        empty and any previously-linked sources (a re-analysis "downgrade")
        are retracted/purged via an empty `POST /frames/{id}/sources` call.
        Otherwise:
            {
                "frame_id": str,
                "filename": str,      # normalized filename actually archived
                "basename": str,      # original incoming filename
                "sources": list[dict],  # enriched; "_source_id" attached where resolved; [] if QC rejected
                "object_name": str,
                "obs_time": str | None,
                "subtraction_performed": bool,
                "quality_flag": str,  # "OK" or the QC rejection flag
            }
        A failure in any individual downstream step (catalog matching,
        photometry, posting sources, the archive move itself) is caught and
        logged — it degrades the result but does not turn it into `None`;
        the frame is still registered and its (possibly incompletely
        enriched) sources are still returned.
    """
    fits_path = _resolve_bare_filename(fits_path)
    basename = os.path.basename(fits_path)
    # Note: "filename" is a reserved key in logging.LogRecord (set to the
    # source file name of the logger call). Use "fits_filename" instead so
    # that extra= does not clash with that built-in attribute.
    extra = {"fits_filename": basename}

    if not os.path.isfile(fits_path):
        # A stale item (the file was archived or deleted since it was
        # queued): stop before anything is registered. It used to go on and
        # POST an empty frame record, which the API refused for want of
        # obs_time (three such items on 2026-11-28).
        raise FileNotFoundError(f"FITS file not found: {fits_path}")

    # ------------------------------------------------------------------
    # Step 0 — Refuse what isn't a single exposure; one-shot-colour frames
    # become mono before anything reads them
    # ------------------------------------------------------------------
    if _reject_unsupported_frame(fits_path, extra):
        return None
    _convert_cfa_frame(fits_path, extra)

    # ------------------------------------------------------------------
    # Step 1 — Header extraction and normalization
    # ------------------------------------------------------------------
    header: dict = fits_header.extract_headers(fits_path)

    # No FILTER card: take the filter the capture program put in the path
    # (normalizer.extract_filter_from_path()) — Lights (also a frame with no
    # type at all, which is processed as one) and Flats, the frame types a
    # filter belongs to.
    observation = header.get("observation")
    if normalizer is not None and isinstance(observation, dict) and not observation.get("filter"):
        frame_type, _ = normalizer.normalize_frame_type(observation.get("frame_type"))
        # None: no IMAGETYP — such a frame is processed as a Light.
        path_filter = (
            normalizer.extract_filter_from_path(fits_path) if frame_type in ("Light", "Flat", None) else None
        )
        if path_filter is not None:
            observation["filter"] = path_filter
            normalizer.update_fits_filter_header(fits_path, path_filter)
            logger.info(
                "No FILTER header — using %r from the file name/directory", path_filter,
                extra=extra,
            )

    # Apply normalization if enabled in config
    if config.NORMALIZE_ENABLED and normalizer is not None:
        header = normalizer.normalize_headers(header)

    # Get object name for directory organization (from the filename when the
    # OBJECT header is empty)
    object_name: str = _apply_filename_object_fallback(header, basename)

    # Write normalized object name back to FITS file — never the "missing"
    # sentinel itself
    if config.NORMALIZE_ENABLED and normalizer is not None and object_name != "_UNKNOWN":
        normalizer.update_fits_object_header(fits_path, object_name)

    # Generate filename (normalized if enabled)
    original_filename = basename
    if config.NORMALIZE_ENABLED and normalizer is not None:
        observation = header.get("observation", {})
        normalized_filename = normalizer.generate_normalized_filename(
            object_name=object_name,
            frame_type=observation.get("frame_type"),
            filter_name=observation.get("filter"),
            exptime=observation.get("exptime"),
            obs_time=header.get("obs_time"),
            camera=(header.get("instrument") or {}).get("camera"),
        )
    else:
        normalized_filename = basename

    if normalized_filename != original_filename:
        logger.info('Processing "%s" (%s) → %s', original_filename, object_name, normalized_filename, extra=extra)
    else:
        logger.info('Processing "%s" (%s)', original_filename, object_name, extra=extra)

    # ------------------------------------------------------------------
    # Step 1.5 — Early exit for calibration frames (Dark, Flat, Bias)
    # ------------------------------------------------------------------
    frame_type: str | None = header.get("observation", {}).get("frame_type")
    if archive_layout.is_calibration(frame_type):
        dest_dir = archive_layout.destination_for(header)
        dest_path = os.path.join(dest_dir, normalized_filename)
        os.makedirs(dest_dir, exist_ok=True)
        if os.path.abspath(fits_path) != os.path.abspath(dest_path):
            # One night directory holds every object's calibration frames,
            # named by camera — never overwrite one already there.
            dest_path = qc._unique_destination(dest_path)
            shutil.move(fits_path, dest_path)
        archive_layout.make_readable(dest_path)
        _cleanup_astap_files(fits_path)
        _cleanup_empty_incoming_parents(fits_path)
        logger.info("Archived %s frame: %s → %s", frame_type, basename, dest_path, extra=extra)
        return None

    # ------------------------------------------------------------------
    # Step 2 — Quality control
    #
    # move_on_reject=False: the pipeline itself now owns this file's fate
    # (see Step 8 below) instead of letting qc.py move it out from under us
    # before the frame + its QC metrics can be registered with the API. A
    # QC-failed frame is no longer silently dropped — it's still archived
    # under FITS_ARCHIVE/{object}/{filter}/ like any other frame, just with no
    # sources/astrometry/photometry run against it (see the quality_flag
    # branch right below).
    # ------------------------------------------------------------------
    qc_result: dict = await qc.analyze(fits_path, move_on_reject=False)
    quality_flag: str = qc_result.get("quality_flag", "BAD")

    logger.info(
        "QC: flag=%s fwhm=%.2f stars=%d",
        quality_flag,
        qc_result.get("fwhm_median") or 0.0,
        qc_result.get("star_count") or 0,
        extra=extra,
    )

    if quality_flag != "OK":
        # No early return: the frame is still registered (Step 6), its
        # source list is retracted/purged via an empty POST /frames/{id}/sources
        # call (Step 7 — a no-op if it was never OK before, or the exact
        # mechanism a re-analysis "downgrade" relies on if it used to be OK),
        # and the file is still archived (Step 8) so a later re-analysis
        # (after tuning QC thresholds) can find it again via
        # _resolve_bare_filename().
        logger.warning(
            "QC rejected %s: %s — registering frame with QC metrics only, no sources",
            basename, quality_flag, extra=extra,
        )

    # qc.analyze() reports fwhm_median in "arcsec" when the frame's headers
    # carried enough info to derive a plate scale, otherwise in raw "pixels"
    # (see modules/qc.py's _read_pixel_scale()). Both astrometry.solve() and
    # subtraction.run() below treat this value as an angular PSF FWHM to
    # tighten their own detection filters — passing a pixel count through as
    # if it were arcsec would silently corrupt those filters (e.g. all-sky
    # cameras/lenses with no XPIXSZ/FOCALLEN headers), so only pass it on
    # when the unit actually matches.
    #
    # This is the provisional anchor, good enough for the solve itself to
    # start from; it is replaced below by one converted with the scale the
    # solve actually finds (audit 2026-08-18, finding M16).
    psf_fwhm_arcsec: float | None = (
        qc_result.get("fwhm_median")
        if qc_result.get("fwhm_unit") == "arcsec"
        else None
    )
    # The same measurement before any plate scale was applied to it, so
    # every consumer below can convert it with the solved scale instead of
    # the header's claim about the optical setup.
    psf_fwhm_px: float | None = qc_result.get("fwhm_median_px")

    # ------------------------------------------------------------------
    # Step 3 — Astrometry (optional)
    #
    # Skipped entirely when QC rejected this frame — every step through 5.6
    # below (subtraction, catalog matching, photometry, forced photometry)
    # is already guarded on `astro_result`/`sources` being non-empty, so
    # leaving astro_result == {} here is sufficient to cascade-skip all of
    # them without touching their own conditions.
    # ------------------------------------------------------------------
    astro_result: dict = {}
    # The solve check asked Gaia and got no answer: a wrong solve may stand.
    solve_unchecked = False

    def _gaia_lookup(ra: float, dec: float, fov: float) -> list[dict]:
        nonlocal solve_unchecked
        try:
            return catalog_matcher.get_gaia_stars_or_raise(ra, dec, fov)
        except Exception:
            solve_unchecked = True
            raise

    if quality_flag != "OK":
        logger.debug(
            "QC rejected — skipping astrometry/subtraction/catalog matching/photometry",
            extra=extra,
        )
    elif astrometry is not None:
        try:
            astro_result = await astrometry.solve(
                fits_path,
                psf_fwhm_arcsec=psf_fwhm_arcsec,
                psf_fwhm_px=psf_fwhm_px,
                gaia_lookup=_gaia_lookup if catalog_matcher is not None else None,
            )
            logger.info(
                "Astrometry: ra=%.4f dec=%.4f sources=%d",
                astro_result.get("ra_center") or 0.0,
                astro_result.get("dec_center") or 0.0,
                len(astro_result.get("sources") or []),
                extra=extra,
            )
        except Exception as exc:
            logger.error(
                "Astrometry failed: %s — continuing with empty result",
                exc,
                extra=extra,
            )
            astro_result = {}
    else:
        logger.debug("Astrometry module not available — skipping", extra=extra)

    # Stop here rather than after matching: that would only ask Gaia again.
    if solve_unchecked and wait_for_catalogs and "Gaia DR3" in config.CATALOG_OUTAGE_WAIT_FOR:
        _cleanup_astap_files(fits_path)
        raise CatalogUnavailable(["Gaia DR3"])

    # ------------------------------------------------------------------
    # Re-anchor the PSF estimate onto the solved plate scale.
    #
    # QC measured the frame's median PSF in pixels and converted it with
    # whatever plate scale the headers implied. Every consumer from here on
    # — subtraction's minimum-FWHM floor, forced photometry's aperture
    # sizing and blend radius, the QCFWHM this frame is archived with —
    # converts that arcsec figure straight back into pixels using the
    # *solved* scale, so a header describing a different optical setup than
    # the telescope actually had (an unaccounted reducer/Barlow, a swapped
    # camera, a wrong FOCALLEN) skewed every one of them by the ratio
    # between the two scales (audit 2026-08-18, finding M16).
    #
    # astrometry.solve() has already done this for its own extraction step;
    # this repeats it for everything downstream of it. A frame whose headers
    # carried no plate scale at all gets an anchor here for the first time.
    #
    # qc_result's own fwhm_median/fwhm_unit are deliberately left alone: they
    # are the numbers this frame's BLUR verdict was decided on, and that
    # verdict is not revisited here.
    # ------------------------------------------------------------------
    solved_pixel_scale = astro_result.get("pixel_scale_arcsec")
    if psf_fwhm_px and solved_pixel_scale and solved_pixel_scale > 0:
        rescaled = psf_fwhm_px * solved_pixel_scale
        if psf_fwhm_arcsec is None:
            logger.info(
                "PSF anchor available for the first time from the solved scale "
                "(%.4f\"/px): FWHM %.3f\" — the headers carried no plate scale",
                solved_pixel_scale, rescaled, extra=extra,
            )
        elif abs(rescaled - psf_fwhm_arcsec) > 0.05 * psf_fwhm_arcsec:
            logger.warning(
                "PSF anchor re-scaled from the header's %.3f\" to the solved %.3f\" "
                "(%.4f\"/px) for subtraction/forced photometry/QCFWHM",
                psf_fwhm_arcsec, rescaled, solved_pixel_scale, extra=extra,
            )
        psf_fwhm_arcsec = rescaled

    # ------------------------------------------------------------------
    # Sources for subtraction / catalog matching / photometry.
    #
    # Use "sources_all" (loose filter) which includes bright saturated
    # objects (asteroids, comets) and faint stars rejected by the strict
    # star filter. This gives more sources for WCS offset correction and
    # ensures moving/transient objects reach the anomaly detector.
    # Falls back to "sources" (strict stars) if sources_all is unavailable.
    #
    # NOTE: this must be assigned BEFORE Step 3.5 (image subtraction) below,
    # which merges its candidates into `sources`. Assigning it later (as an
    # earlier revision of this file did) made `sources` a local variable
    # whose first assignment happened after the read in Step 3.5, raising
    # UnboundLocalError on every frame where subtraction actually found
    # candidates.
    # ------------------------------------------------------------------
    sources: list = astro_result.get("sources_all") or astro_result.get("sources") or []
    sources_stars: list = astro_result.get("sources") or []
    if len(sources) != len(sources_stars):
        logger.info(
            "Using sources_all for catalog matching: %d detections (%d strict stars)  fits_filename=%s",
            len(sources), len(sources_stars), basename,
            extra=extra,
        )

    # ------------------------------------------------------------------
    # Step 3.5 — Image subtraction (transient / moving object detection)
    # Runs against archived frames of the same object + filter.
    # Produces subtraction_candidates: sources confirmed new by pixel diff.
    # These are merged into `sources` and flagged _from_subtraction=True
    # so the anomaly detector can treat them with higher confidence.
    # ------------------------------------------------------------------
    # What each step below came to, for the frame record's `processing`
    # block (_processing_report()): a step that raised is caught and the
    # frame goes on with partial results, so without this nothing outside
    # the log would say the frame was analysed incompletely.
    step_errors: list[str] = ["solve_check"] if solve_unchecked else []
    catalog_status: dict[str, str] = {}
    calibration: str | None = None

    subtraction_info: dict = {"performed": False, "reference_frame_count": 0, "candidates_count": 0}
    if subtraction is not None and astro_result:
        try:
            filter_name = header.get("observation", {}).get("filter")
            archive_object_dir = archive_layout.object_dir(object_name)
            sub_result = await subtraction.run(
                fits_path=fits_path,
                archive_dir=archive_object_dir,
                filter_name=filter_name,
                wcs=astro_result.get("wcs"),
                psf_fwhm_arcsec=psf_fwhm_arcsec,
            )
            sub_candidates = sub_result.get("candidates", [])
            subtraction_info = {
                "performed": sub_result.get("performed", False),
                "reference_frame_count": sub_result.get("reference_frame_count", 0),
                "candidates_count": len(sub_candidates),
            }
            if sub_candidates:
                # Initialise catalog fields so catalog_matcher can process them
                for cand in sub_candidates:
                    cand.setdefault("catalog_name", None)
                    cand.setdefault("catalog_id",   None)
                    cand.setdefault("catalog_mag",  None)
                    cand.setdefault("object_type",  None)
                sources = sources + sub_candidates
                logger.info(
                    "Subtraction found %d candidate(s); total sources for matching: %d  fits_filename=%s",
                    len(sub_candidates), len(sources), basename,
                    extra=extra,
                )
        except Exception as exc:
            step_errors.append("subtraction")
            logger.error(
                "Image subtraction failed: %s — continuing without subtraction",
                exc,
                extra=extra,
            )
    else:
        if subtraction is None:
            logger.debug("Subtraction module not available — skipping", extra=extra)

    # ------------------------------------------------------------------
    # Step 4 — Catalog matching (run BEFORE photometry so Gaia DR3 stars
    #          can be used as reference for zero-point calibration)
    # ------------------------------------------------------------------
    if catalog_matcher is not None and sources:
        try:
            # Build frame_meta with all fields required by catalog_matcher
            frame_meta = {
                "filename": basename,
                "ra_center": astro_result.get("ra_center") or header.get("ra"),
                "dec_center": astro_result.get("dec_center") or header.get("dec"),
                "fov_deg": astro_result.get("fov_deg") or 1.0,
                "naxis1": astro_result.get("naxis1"),
                "naxis2": astro_result.get("naxis2"),
                "obs_time": header.get("obs_time"),
                # Exposure MIDPOINT — the epoch SkyBot's cone search is run
                # at, since DATE-OBS is shutter-open and a moving object has
                # already travelled by mid-exposure (see
                # fits_header.midpoint_time()).
                "obs_time_mid": header.get("obs_time_mid"),
            }
            sources = await catalog_matcher.match(
                sources, frame_meta, catalog_status=catalog_status,
            )
            _apply_wcs_offset_to_solution(astro_result, sources, extra)
            matched_count = sum(1 for s in sources if s.get("catalog_name") is not None)
            logger.info(
                "Catalog matching complete: %d/%d sources matched",
                matched_count,
                len(sources),
                extra=extra,
            )
        except Exception as exc:
            step_errors.append("catalog_matching")
            logger.error(
                "Catalog matching failed: %s — continuing without matches",
                exc,
                extra=extra,
            )
    else:
        if catalog_matcher is None:
            logger.debug("Catalog matcher not available — skipping", extra=extra)

    # A catalog worth waiting for did not answer: stop before anything is
    # registered or moved (CFA conversion and the OBJECT/FILTER header fixes
    # above are idempotent), so the frame can simply be analysed again.
    if wait_for_catalogs:
        unavailable = [c for c in config.CATALOG_OUTAGE_WAIT_FOR if catalog_status.get(c) == "failed"]
        if unavailable:
            _cleanup_astap_files(fits_path)
            raise CatalogUnavailable(unavailable)

    # ------------------------------------------------------------------
    # Step 4.5 — Deduplicate sources sharing a catalog identity.
    #
    # A single physical object can appear more than once in `sources` for
    # this one frame: e.g. a moving MPC-matched asteroid is often detected
    # both by the normal source extractor AND as one or more nearby
    # image-subtraction candidates (MOVING_CONE_ARCSEC is wide — 120" by
    # default — so several nearby diff-image blobs can all independently
    # match the same MPC object). Each such duplicate would otherwise be
    # posted as a separate row to POST /frames/{id}/sources, inflating
    # sources.observation_count for one real observation, and separately
    # classified by anomaly_detector.py — duplicate ASTEROID/COMET rows in
    # `anomalies` for what is physically one object seen once in this frame.
    # Sources with no catalog match are never merged; only entries sharing
    # the same (catalog_name, catalog_id) collapse into one.
    # ------------------------------------------------------------------
    sources = _dedupe_by_catalog_identity(sources, extra)

    # ------------------------------------------------------------------
    # Step 4.5b — Collapse an uncatalogued object's own normal-detection /
    # subtraction-candidate pair. _dedupe_by_catalog_identity() above only
    # catches this when both sides share a catalog identity; an
    # uncatalogued object (e.g. a comet MPC/SkyBot has no ephemeris data
    # for) has none, so its ordinary sep detection and
    # its own subtraction candidate both survived as separate `sources`
    # entries (real incident, 2026-08-11, C_2020_R4_ATLAS frames: every
    # frame produced two MOVING_UNKNOWN anomalies — one per detection path —
    # for what was physically one comet seen once per frame).
    # ------------------------------------------------------------------
    sources = _dedupe_uncatalogued_subtraction_pair(sources, extra)

    # ------------------------------------------------------------------
    # Step 4.6 — Positional dedup: suppress unmatched sources sitting on
    # top of a matched source (deblending artifacts, not real objects).
    # Subtraction candidates are exempt — they carry independent,
    # catalog-free pixel-level evidence, and dropping them here lost real
    # transients flaring in projection near a catalogued star (audit
    # 2026-08-18, finding C6). See the function's own docstring.
    # ------------------------------------------------------------------
    sources = _dedupe_unmatched_near_matched(sources, extra)

    # ------------------------------------------------------------------
    # Step 5 — Photometry (runs AFTER catalog matching to use Gaia DR3
    #          reference stars for magnitude calibration).
    #
    # Photometry is run on `sources` (the full list including sources_all)
    # so that Gaia-matched stars in the list serve as calibration reference.
    # Non-stellar sources (asteroids, galaxies) also get instrumental
    # magnitudes, which is useful for anomaly detection.
    # ------------------------------------------------------------------
    if photometry is not None and sources:
        try:
            # Narrowband (Hα/[OIII]/[SII]/[NII]) frames never get a Gaia
            # zero-point — see photometry.measure()'s skip_calibration
            # docstring and CLAUDE.md's "Filters — real astronomy context".
            # Checked off the raw header filter (not yet necessarily
            # normalized if NORMALIZE_ENABLED is false) via
            # normalizer.is_narrowband(), which normalizes internally.
            skip_calibration = bool(
                normalizer is not None
                and normalizer.is_narrowband(header.get("observation", {}).get("filter"))
            )
            # An 8-bit frame is a stretched, quantized export, not linear ADU
            # (fits_header.is_8bit()) — its zero point would put faint stars
            # ~1 mag too bright and poison every later Δmag comparison.
            if not skip_calibration and _is_8bit_file(fits_path):
                logger.warning(
                    "8-bit frame (BITPIX=8) — photometry stays uncalibrated",
                    extra=extra,
                )
                skip_calibration = True
            # The solved WCS, not the file's own header: that is only
            # corrected at archive time (step 12.5) and may still hold the
            # mount-pointing estimate — see photometry.measure()'s `wcs`.
            sources = await photometry.measure(
                fits_path,
                sources,
                skip_calibration=skip_calibration,
                wcs=(astro_result or {}).get("wcs"),
                filter_name=header.get("observation", {}).get("filter"),
            )
            calibrated_count = sum(1 for s in sources if s.get("calibrated"))
            if skip_calibration:
                calibration = "skipped"
            elif any(s.get("zero_point") is not None for s in sources):
                calibration = "calibrated"
            else:
                calibration = "failed"
            logger.info(
                "Photometry complete: %d sources measured, %d calibrated",
                len(sources),
                calibrated_count,
                extra=extra,
            )
        except Exception as exc:
            step_errors.append("photometry")
            calibration = "failed"
            logger.error(
                "Photometry failed: %s — continuing with uncalibrated sources",
                exc,
                extra=extra,
            )
    else:
        if photometry is None:
            logger.debug("Photometry module not available — skipping", extra=extra)

    # ------------------------------------------------------------------
    # Step 5.5 — Populate the unified "mag" field.
    #
    # This is the field the API payload documents (POST /frames/{id}/sources)
    # and the one anomaly_detector.py reads for magnitude-change comparisons
    # (VARIABLE_STAR / BINARY_STAR / SUPERNOVA_CANDIDATE). photometry.measure()
    # only ever sets mag_instrumental/mag_calibrated — never "mag" itself —
    # so without this step every source's "mag" stayed at whatever
    # placeholder it had before (None for catalog/subtraction candidates),
    # delta_mag in anomaly_detector.py was always None, and no
    # magnitude-change anomaly could ever fire.
    #
    # "mag" is ONLY ever the Gaia-calibrated magnitude — never a fallback to
    # the uncalibrated instrumental one. mag_instrumental = -2.5*log10(flux_ADU)
    # has no absolute zero-point and is not a real magnitude on its own; when
    # a frame has fewer than 3 Gaia DR3 references (e.g. a narrow/crowded
    # field), photometry.py sets calibrated=False for every source in it, and
    # an earlier revision of this step fell back to mag_instrumental in that
    # case — which is exactly what produced the extreme (e.g. -15) "magnitude"
    # values once seen in the anomalies table. Sources without a calibrated
    # magnitude simply get mag=None — delta_mag-based classifications
    # correctly don't fire for them rather than firing on a meaningless number.
    # ------------------------------------------------------------------
    # Also tag every source with this frame's own (normalized, if enabled)
    # filter as "_filter" — leading underscore because, like "_source_id",
    # it's internal-only and api_client._to_wire_source() strips it before
    # POST /frames/{id}/sources (source_observations has no filter column;
    # the frame-level filter already travels via POST /frames' own
    # "observation.filter"). anomaly_detector.py reads it to restrict its
    # historical Δmag comparison to same-filter detections only — comparing
    # an L-band magnitude against an old R-band or Hα epoch is a color-term
    # artifact, not real variability (see that module's section in
    # CLAUDE.md's "Filters — real astronomy context").
    frame_filter = header.get("observation", {}).get("filter")

    def _tag_mag_and_filter(source_list: list) -> None:
        for _src in source_list:
            _src["mag"] = _src.get("mag_calibrated") if _src.get("calibrated") else None
            _src["_filter"] = frame_filter

    _tag_mag_and_filter(sources)

    # ------------------------------------------------------------------
    # Step 5.6 — Forced photometry / reverse matching (see
    # modules/forced_photometry.py).
    #
    # A second, independent pass: for every Gaia DR3 star / MPC object in
    # this frame's footprint with no corresponding entry in `sources`,
    # measure the flux at its predicted pixel position anyway instead of
    # silently treating it as "not detected". Runs AFTER Step 5 because it
    # needs this frame's own zero_point (read off any already-measured
    # source — photometry.measure() sets the same "zero_point" on every
    # source it returns) to calibrate its own measurements the same way.
    # Runs AFTER Step 5.5 above rather than before it, so the numbering
    # stays in execution order; its own results are tagged with "mag"/
    # "_filter" via the same _tag_mag_and_filter() helper instead of by a
    # second pass over the whole (by-then-larger) `sources` list.
    #
    # gaia_stars/mpc_objects are NOT re-queried: catalog_matcher.get_gaia_stars()/
    # get_mpc_objects() are cache hits against the exact query Step 4's
    # catalog_matcher.match() already made for this same field a moment ago
    # — see that module's section in CLAUDE.md.
    # ------------------------------------------------------------------
    if forced_photometry is not None and astro_result and catalog_matcher is not None:
        try:
            zero_point = next((s.get("zero_point") for s in sources if s.get("zero_point") is not None), None)
            zero_point_err = next((s.get("zero_point_err") for s in sources if s.get("zero_point_err") is not None), None)
            # The colour part of the same solution, read off the same way —
            # so a forced measurement is transformed to Gaia's G system on
            # exactly the terms an ordinary measured source was (audit
            # 2026-08-18, finding H5). All three stay at their "no colour term
            # fitted" defaults when photometry never fitted one.
            color_term = next((s.get("_color_term") for s in sources if s.get("_color_term")), 0.0) or 0.0
            color_ref = next((s.get("_color_ref") for s in sources if s.get("_color_ref") is not None), None)
            color_scatter = next((s.get("_color_scatter") for s in sources if s.get("_color_scatter")), 0.0) or 0.0
            gaia_stars = catalog_matcher.get_gaia_stars(
                astro_result.get("ra_center") or header.get("ra") or 0.0,
                astro_result.get("dec_center") or header.get("dec") or 0.0,
                astro_result.get("fov_deg") or 1.0,
            )
            mpc_objects = catalog_matcher.get_mpc_objects(
                astro_result.get("ra_center") or header.get("ra") or 0.0,
                astro_result.get("dec_center") or header.get("dec") or 0.0,
                # Must be the exact epoch step 8's match() queried with — it
                # is part of the SkyBot cache key, so anything else turns this
                # accessor's intended cache hit into a second network round
                # trip against a different epoch.
                header.get("obs_time_mid") or header.get("obs_time") or "",
                astro_result.get("fov_deg") or 1.0,
            )
            forced_sources = await forced_photometry.run(
                fits_path,
                sources,
                gaia_stars=gaia_stars,
                mpc_objects=mpc_objects,
                wcs=astro_result.get("wcs"),
                naxis1=astro_result.get("naxis1"),
                naxis2=astro_result.get("naxis2"),
                zero_point=zero_point,
                zero_point_err=zero_point_err,
                obs_time=header.get("obs_time_mid") or header.get("obs_time"),
                psf_fwhm_arcsec=psf_fwhm_arcsec,
                color_term=color_term,
                color_ref=color_ref,
                color_scatter=color_scatter,
            )
            if forced_sources:
                _tag_mag_and_filter(forced_sources)
                sources = sources + forced_sources
                logger.info(
                    "Forced photometry recovered %d catalog position(s) not caught by blind "
                    "detection; total sources: %d",
                    len(forced_sources), len(sources),
                    extra=extra,
                )
        except Exception as exc:
            step_errors.append("forced_photometry")
            logger.error(
                "Forced photometry failed: %s — continuing without it",
                exc,
                extra=extra,
            )
    else:
        if forced_photometry is None:
            logger.debug("Forced photometry module not available — skipping", extra=extra)

    # ------------------------------------------------------------------
    # Step 5.7 — Cross-catalog duplicate dedup.
    #
    # Forced photometry (Step 5.6) can re-add a star that catalog_matcher.match()
    # (Step 4) already matched to an earlier catalog in its sequential-exclusive
    # order (Simbad → Gaia DR3 → 2MASS → Pan-STARRS → MPC) — see
    # _dedupe_cross_catalog_duplicates()'s own docstring for the exact mechanism
    # and the real incident this fixes.
    # ------------------------------------------------------------------
    sources = _dedupe_cross_catalog_duplicates(sources, extra)

    # ------------------------------------------------------------------
    # Step 6 — Post frame to API
    # ------------------------------------------------------------------
    if api_client is None:
        logger.warning(
            "API client not available — skipping all API steps and archive move",
            extra=extra,
        )
        return None

    processing = _processing_report(
        quality_flag=quality_flag,
        astro_result=astro_result,
        catalog_status=catalog_status,
        calibration=calibration,
        sources=sources,
        subtraction_info=subtraction_info,
        step_errors=step_errors,
    )
    if processing["status"] not in ("OK", "SKIPPED"):
        logger.warning(
            "Frame analysed incompletely (%s): %s — re-run ANALYZE once the cause is gone",
            processing["status"], ", ".join(processing["issues"]),
            extra=extra,
        )

    frame_data: dict = _build_frame_payload(
        fits_path, header, qc_result, astro_result,
        filename=normalized_filename,
        processing=processing,
    )

    try:
        frame_id: str = await api_client.post_frame(frame_data)
        logger.info("Frame registered: frame_id=%s", frame_id, extra=extra)
    except Exception as exc:
        logger.error("Failed to register frame %s: %s", basename, exc, extra=extra)
        # Clean up astap temp files even on failure
        _cleanup_astap_files(fits_path)
        # Raised, not `return None`: None means "nothing to register"
        # (calibration, unsupported) and the worker reports it DONE — a frame
        # the API never took was reported done and left in incoming
        # (2026-11-05). The file stays where it is; the item fails.
        raise RuntimeError(f"Frame {basename} could not be registered: {exc}") from exc

    # ------------------------------------------------------------------
    # Step 7 — Post sources (includes catalog match info from step 4)
    #
    # The API returns `source_ids`, positionally parallel to `sources`, so
    # each source dict can be tagged with its resolved `sources.id` here.
    # anomaly_detector.py reads this back (as "_source_id") to populate
    # `anomalies[].source_id` — otherwise the API has no way to know which
    # catalog source an anomaly refers to.
    # ------------------------------------------------------------------
    # Whether this run's source list actually reached the API. A None return
    # means the 3-attempt retry was exhausted (or the API refused the batch),
    # and unlike the frame record — already registered, and the file already
    # archived — that payload is simply gone unless the work is re-queued.
    sources_posted = True
    try:
        source_ids = await api_client.post_sources(frame_id, basename, sources)
        if source_ids is None:
            sources_posted = False
        logger.debug(
            "Sources posted: frame_id=%s count=%d",
            frame_id,
            len(sources),
            extra=extra,
        )
        if source_ids is not None and len(source_ids) == len(sources):
            for src, source_id in zip(sources, source_ids):
                src["_source_id"] = source_id
        elif source_ids is not None:
            logger.warning(
                "post_sources returned %d source_ids for %d sources — "
                "length mismatch, not attaching source_id to anomalies",
                len(source_ids),
                len(sources),
                extra=extra,
            )
    except Exception as exc:
        sources_posted = False
        logger.error(
            "Failed to post sources: frame_id=%s error=%s — continuing",
            frame_id,
            exc,
            extra=extra,
        )

    # ------------------------------------------------------------------
    # Step 8 — Archive move and cleanup.
    #
    # Runs immediately after posting sources — NOT after anomaly detection.
    # Anomaly detection (Module 2) never touches the local file, so there is
    # no reason to keep it sitting in FITS_INCOMING any longer than this;
    # doing so would also block Module 2 from ever running as a standalone
    # task well after this function has returned (see module docstring).
    # ------------------------------------------------------------------
    try:
        # Bake astap's verified, freshly-solved WCS into fits_path's own
        # header before it gets archived — see _write_solved_wcs()'s
        # docstring below for why (2026-08-06 UGC_6930 incident).
        solved_wcs = astro_result.get("wcs")
        if solved_wcs is not None:
            _write_solved_wcs(fits_path, solved_wcs)

        # Stamp this frame's own QC verdict into the header too, so that a
        # LATER frame's subtraction can tell what it is about to stack
        # without an API round-trip — see _write_qc_headers()'s docstring.
        # The FWHM stamped is the solved-scale anchor, not qc_result's own
        # header-scale figure: subtraction screens a reference's QCFWHM
        # against the new frame's psf_fwhm_arcsec, which is this same
        # quantity, so the two have to be measured the same way.
        _write_qc_headers(fits_path, qc_result, fwhm_arcsec=psf_fwhm_arcsec)

        # {object}/{filter}/ — see modules/archive_layout.py
        dest_dir = archive_layout.destination_for(header)
        os.makedirs(dest_dir, exist_ok=True)

        # Rename file to normalized filename (if normalization enabled)
        dest_path = os.path.join(dest_dir, normalized_filename)
        if os.path.abspath(fits_path) != os.path.abspath(dest_path):
            shutil.move(fits_path, dest_path)
        else:
            # Re-analysis of an already-archived frame (see
            # _resolve_bare_filename()): fits_path already IS dest_path.
            logger.debug("Already at archive destination (re-analysis): %s", dest_path, extra=extra)
        # The archive is browsed over SFTP by another account: a frame that
        # arrived 0600 would be archived 0600 — see archive_layout.make_readable().
        archive_layout.make_readable(dest_path)

        logger.info("Archived: %s → %s", original_filename, dest_path, extra=extra)

        # Clean up astap temporary files (.ini, .wcs) left in incoming directory
        _cleanup_astap_files(fits_path)

        # Remove empty parent directories inside FITS_INCOMING (e.g. after
        # processing incoming/m31/frame.fits the now-empty m31/ is removed).
        _cleanup_empty_incoming_parents(fits_path)

        archive_path = dest_path
    except Exception as exc:
        archive_path = None
        logger.error("Failed to archive file: %s", exc, extra=extra)

    # Re-queue this frame when its source list never reached the API. Queued
    # only after the archive move, and against the ARCHIVE path, because that
    # is where the file will be by the time the worker picks the task up. If
    # the move itself failed, the file is still where it arrived — queue
    # against that path rather than dropping the recovery altogether.
    recovery_path = archive_path or (fits_path if os.path.exists(fits_path) else None)
    if not sources_posted and recovery_path:
        await _queue_recovery_task(
            "ANALYZE",
            {"filename": recovery_path},
            recovery_attempt,
            f"frame_id={frame_id}: {len(sources)} source(s) could not be posted",
            extra,
        )

    return {
        "frame_id": frame_id,
        "filename": normalized_filename,
        "basename": basename,
        "sources": sources,
        "object_name": object_name,
        "obs_time": header.get("obs_time"),
        "obs_time_mid": header.get("obs_time_mid"),
        "subtraction_performed": subtraction_info.get("performed", False),
        "quality_flag": quality_flag,
    }


def _frame_exptime(frame: dict) -> float | None:
    """
    Read a frame record's exposure time from GET /frames/{id}, tolerating
    both the flattened and the nested ("observation") shapes.
    """
    candidates = [frame.get("exptime")]
    observation = frame.get("observation")
    if isinstance(observation, dict):
        candidates.append(observation.get("exptime"))

    for value in candidates:
        if value is None:
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            continue
    return None


# ---------------------------------------------------------------------------
# Stage 2 — anomaly detection (Module 2)
# ---------------------------------------------------------------------------


async def detect_anomalies_for_frame_data(
    frame_id: str,
    sources: list,
    frame_meta: dict,
    *,
    post_filename: str,
    recovery_attempt: int = 0,
    fail_unrecovered: bool = False,
) -> list[dict]:
    """
    Classify anomalies for an already-in-memory `sources` list and post the
    result to the API. The core of Module 2 — shared by `run()` (called
    right after `analyze_frame()`, same process) and
    `detect_anomalies_for_frame_id()` below (called with `sources`
    reconstructed from the API for a standalone task).

    Parameters
    ----------
    frame_id:
        Frame ID this classification is for.
    sources:
        Enriched source dicts (ra, dec, mag, catalog_name, catalog_id,
        object_type, elongation, saturated, near_edge, "_from_subtraction",
        "_source_id" — see modules/anomaly_detector/'s `detect()`).
    frame_meta:
        Dict with at least "filename" and "obs_time" — the two fields
        anomaly_detector.py actually reads (used for logging and the
        before_time bound of its history queries).
    fail_unrecovered:
        Raise RuntimeError when detection or the post failed on an API outage
        and the recovery DETECT_ANOMALIES task could not be queued either —
        the task worker's path, so the item is reported FAILED rather than
        DONE (see `_queue_recovery_task()`).
    post_filename:
        Filename to send with `POST /frames/{id}/anomalies` — kept as a
        separate parameter from `frame_meta["filename"]` because `run()`
        historically posts the *normalized* filename here while logging
        under the frame's *original* incoming basename; preserved rather
        than unified so existing behavior doesn't shift.

    Returns
    -------
    list[dict]
        The anomaly dicts (whatever anomaly_detector.detect() returned, or
        [] if the module is unavailable or classification failed). Posted to
        the API only when classification actually ran to completion: an empty
        list IS a valid, meaningful payload when detection genuinely found
        nothing, but POST /frames/{id}/anomalies REPLACES the frame's whole
        anomaly set (docs/API.md), so posting one because detection FAILED
        would erase anomalies a previous successful run had already stored
        (audit 2026-08-18, finding C8).
    """
    extra = {"fits_filename": frame_meta.get("filename", post_filename)}

    anomalies: list = []
    # Whether classification actually ran to completion. POST
    # /frames/{id}/anomalies REPLACES the frame's whole anomaly set, so an
    # empty list is only a meaningful payload when detection genuinely found
    # nothing. Posting [] because detection FAILED would erase every anomaly
    # already stored for this frame — including ones a previous, successful
    # run found — turning one transient failure (a Horizons outage, a network
    # blip mid-batch) into permanent data loss (audit 2026-08-18, finding C8).
    detection_ok = False
    unrecovered: str | None = None
    if anomaly_detector is not None:
        try:
            anomalies = await anomaly_detector.detect(frame_id, sources, sources, frame_meta)
            detection_ok = True
            logger.debug(
                "Anomaly detection complete: %d anomalies",
                len(anomalies),
                extra=extra,
            )
        except HistoryUnavailable as exc:
            # The API could not be asked for history — a transient outage, so
            # the same detection is worth redoing later from stored data.
            logger.error(
                "Anomaly detection stopped: %s — stored anomalies left untouched, "
                "re-queueing detection",
                exc,
                extra=extra,
            )
            reason = f"frame_id={frame_id}: history unavailable during anomaly detection"
            if not await _queue_recovery_task(
                "DETECT_ANOMALIES", {"frame_id": frame_id}, recovery_attempt, reason, extra,
            ):
                unrecovered = reason
        except Exception as exc:
            logger.error(
                "Anomaly detection failed: %s — leaving this frame's stored "
                "anomalies untouched rather than replacing them with an empty set",
                exc,
                extra=extra,
            )
    else:
        logger.debug("Anomaly detector not available — skipping", extra=extra)

    if api_client is not None and detection_ok:
        posted = False
        try:
            posted = bool(await api_client.post_anomalies(frame_id, post_filename, anomalies))
            logger.debug(
                "Anomalies posted: frame_id=%s count=%d",
                frame_id,
                len(anomalies),
                extra=extra,
            )
        except Exception as exc:
            logger.error(
                "Failed to post anomalies: frame_id=%s error=%s — continuing",
                frame_id,
                exc,
                extra=extra,
            )

        # Same reasoning as the source list above (audit 2026-08-18, finding
        # H19): detection ran to completion, so these anomalies are real
        # results, and losing them to an exhausted retry leaves the frame
        # silently missing them. DETECT_ANOMALIES reruns from stored data
        # alone — no local FITS access — so it is cheap to redo.
        if not posted:
            reason = f"frame_id={frame_id}: {len(anomalies)} anomaly/anomalies could not be posted"
            if not await _queue_recovery_task(
                "DETECT_ANOMALIES", {"frame_id": frame_id}, recovery_attempt, reason, extra,
            ):
                unrecovered = reason

    if unrecovered and fail_unrecovered:
        raise RuntimeError(f"{unrecovered}, and no recovery task could be queued")

    return anomalies


def _from_wire_source(api_source: dict, frame_filter: str | None = None) -> dict:
    """
    Translate one entry of GET /frames/{id}/sources' response into the
    internal shape modules/anomaly_detector/ expects — the inverse of
    api_client._to_wire_source(). Used by detect_anomalies_for_frame_id()
    below to reconstruct a frame's `sources` list purely from API data, with
    no in-memory state carried over from when the frame was first analyzed.

    `frame_filter` is the parent frame's own filter (GET /frames/{id}'s
    flattened "filter" field) — every source in a GET /frames/{id}/sources
    response was observed on that one frame, so they all share it. There is
    no per-source filter field on the wire (source_observations has no such
    column; see api_client.py) — this is the standalone-task counterpart of
    analyze_frame()'s in-memory "_filter" tagging (Step 5.5), needed so
    anomaly_detector.py's same-filter Δmag comparison also works when
    DETECT_ANOMALIES is re-run later as its own task.
    """
    return {
        "ra": api_source.get("ra"),
        "dec": api_source.get("dec"),
        "mag": api_source.get("mag"),
        "catalog_name": api_source.get("catalog_name"),
        "catalog_id": api_source.get("catalog_id"),
        "object_type": api_source.get("object_type"),
        "elongation": api_source.get("elongation") or 0.0,
        # Size and brightness as measured: the residual check sizes its radius
        # from the FWHM and falls back to the flux on a frame without
        # calibrated magnitudes; the light-curve VARIABLE_STAR test reads the
        # FWHM against the frame's PSF. Without them a standalone run fell
        # back to a fixed radius and skipped the flux comparison.
        "fwhm": api_source.get("fwhm"),
        "flux": api_source.get("flux"),
        # Photometric quality, carried so that a standalone DETECT_ANOMALIES
        # re-run judges a source on the same terms an in-process run does:
        # mag_err feeds the Δmag significance test (audit 2026-08-18, finding
        # M3) and snr the edge-zone test for a subtraction candidate (H11).
        # Both are persisted on source_observations — they carry no leading
        # underscore, so api_client._to_wire_source() sends them — and both
        # stay None when an older row predates them, which each consumer
        # already treats as "no evidence".
        "mag_err": api_source.get("mag_err"),
        "snr": api_source.get("snr"),
        "saturated": bool(api_source.get("saturated")),
        # No leading underscore on the wire, same as "saturated" — see
        # astrometry/_extraction.py's near_edge comment for why it must survive here.
        "near_edge": bool(api_source.get("near_edge")),
        "_from_subtraction": bool(api_source.get("from_subtraction")),
        "_forced_photometry": bool(api_source.get("forced")),
        "_source_id": api_source.get("source_id"),
        "_filter": frame_filter,
    }


async def detect_anomalies_for_frame_id(frame_id: str, recovery_attempt: int = 0) -> list[dict]:
    """
    Standalone DETECT_ANOMALIES worker entry point.

    Reconstructs a frame's `sources` list purely from the API
    (GET /frames/{id}, GET /frames/{id}/sources) and runs anomaly detection
    against it — no local FITS access needed at all. This is what lets
    anomaly detection be re-run for an already-analyzed frame (a fixed or
    new classifier, or simply an object's entire observation history at
    once, old and new frames alike) without re-running astrometry/photometry.

    Returns
    -------
    list[dict]
        Same shape as detect_anomalies_for_frame_data(), with one addition:
        every anomaly that has a "source_id" also gets a "_designation" key
        (its mpc_designation if set, else the matching source's catalog_id,
        else None) — see modules/finder_chart.py's designation-title
        feature. worker.py reads this to build a GENERATE_CHARTS task's
        per-item payload without a second round trip. [] if the frame
        doesn't exist, the API client isn't configured, or the fetch fails.
    """
    if api_client is None:
        logger.warning("detect_anomalies_for_frame_id: API client not available")
        return []

    try:
        frame = await api_client.get_frame(frame_id, raise_on_error=True)
    except Exception as exc:
        # The API failed, which is not "no such frame": reporting the item
        # DONE would leave the frame silently undetected (real incident,
        # 2026-11-05 — a 500 burst read as "not found"). Redo it later, like
        # a history outage; fail the item if even that cannot be queued.
        reason = f"frame_id={frame_id}: frame record unavailable ({exc})"
        if not await _queue_recovery_task(
            "DETECT_ANOMALIES", {"frame_id": frame_id}, recovery_attempt, reason,
            {"fits_filename": None, "frame_id": frame_id},
        ):
            raise RuntimeError(f"{reason}, and no recovery task could be queued") from exc
        return []
    if frame is None:
        logger.warning("detect_anomalies_for_frame_id: frame_id=%s not found", frame_id)
        return []

    quality_flag = frame.get("quality_flag")
    if quality_flag is not None and quality_flag != "OK":
        # QC-failed frame — it has no sources (see analyze_frame()), so
        # there is nothing to classify. Silently skip rather than posting an
        # empty anomaly set: a DETECT_ANOMALIES task item for such a frame
        # (e.g. submitted as part of a batch spanning an object's whole
        # observation history) is simply a no-op, not a failure.
        logger.info(
            "detect_anomalies_for_frame_id: frame_id=%s quality_flag=%s — skipping (no sources)",
            frame_id, quality_flag,
        )
        return []

    api_sources = await api_client.get_frame_sources(frame_id)
    if api_sources is None:
        # Not "a frame with no sources": classifying an empty list would post
        # [] and replace the frame's stored anomalies. Fail the item instead.
        raise RuntimeError(f"could not fetch the sources of frame_id={frame_id}")
    frame_filter = frame.get("filter")
    sources = [_from_wire_source(s, frame_filter) for s in api_sources]

    frame_meta = {
        "filename": frame.get("filename"),
        "obs_time": frame.get("obs_time"),
        # Recomputed from stored data rather than carried over: this path has
        # no local FITS access at all. The exposure time is flattened onto the
        # frame record by some API versions and nested under "observation" by
        # others — try both before giving up and using the start time.
        "obs_time_mid": fits_header.midpoint_time(
            frame.get("obs_time"),
            _frame_exptime(frame),
        ),
        # The stored record itself: which optics took the frame and its QC
        # seeing (see anomaly_detector.detect()).
        "frame": frame,
    }

    anomalies = await detect_anomalies_for_frame_data(
        frame_id,
        sources,
        frame_meta,
        post_filename=frame.get("filename") or "<unknown>",
        recovery_attempt=recovery_attempt,
        fail_unrecovered=True,
    )

    # Same "prefer mpc_designation, fall back to catalog_id via source_id"
    # rule as generate_charts_for_anomalies() below uses for the in-memory
    # case — see that function's comment for the real incident this guards
    # against (a shared/stale sources.catalog_id).
    catalog_id_by_source_id = {
        s["_source_id"]: s["catalog_id"]
        for s in sources
        if s.get("_source_id") and s.get("catalog_name") and s.get("catalog_id")
    }
    for anomaly in anomalies:
        source_id = anomaly.get("source_id")
        if source_id:
            anomaly["_designation"] = anomaly.get("mpc_designation") or catalog_id_by_source_id.get(source_id)

    return anomalies


# ---------------------------------------------------------------------------
# Stage 3 — finder charts (Module 3)
# ---------------------------------------------------------------------------


async def generate_charts_for_source_ids(
    anomaly_types_by_source_id: dict,
    designation_by_source_id: dict | None = None,
) -> dict:
    """
    Standalone GENERATE_CHARTS worker entry point — a thin wrapper kept for
    a consistent pipeline.py import surface; all the real batching logic
    lives in modules/finder_chart.py. Safe to call with every source_id a
    GENERATE_CHARTS task covers at once, regardless of how many frames they
    originally came from — one call renders and uploads every one of them.

    `anomaly_types_by_source_id` maps each source_id to a LIST of
    anomaly_types requesting a chart for it (not a single value) — a source
    can legitimately be classified more than one way over its lifetime (see
    modules/finder_chart.py's module docstring), and each distinct style
    those types imply gets its own chart rather than one arbitrarily
    overwriting the rest. A list entry of None is valid — a chart requested
    directly for a source with no anomaly behind it at all (e.g.
    observatory-api's `/ui/sources/generate-charts`, which never sets
    payload.anomaly_type — see worker.py's `_run_charts_task()`). That's not
    a missing/invalid entry; modules/finder_chart.py picks a sensible
    fallback style for it (see that module's `_style_for_source()`).

    Returns
    -------
    dict
        source_id -> {anomaly_type: bool} (True on successful chart update
        for that type's style). {} if the module is unavailable, charting is
        disabled (CHART_ENABLED=false), or `anomaly_types_by_source_id` is
        empty.
    """
    if finder_chart is None or not config.CHART_ENABLED or not anomaly_types_by_source_id:
        return {}
    return await finder_chart.update_charts_for_sources(anomaly_types_by_source_id, designation_by_source_id)


async def generate_charts_for_anomalies(sources: list, anomalies: list) -> dict:
    """
    Build the (source_id -> [anomaly_type, ...]) / (source_id -> designation)
    maps from an in-memory `sources` + `anomalies` pair and update every
    affected source's finder chart(s) in one batch. This is what `run()`
    uses right after `detect_anomalies_for_frame_data()`, in the same
    process.

    Grouped by source_id, collecting every anomaly_type seen for it (not
    just the first) — a source can, in principle, end up with more than one
    anomaly on the very same frame (e.g. the API resolving "_source_id"
    positionally onto the same row for two different detections — see the
    designation-resolution caveat below), and modules/finder_chart.py needs
    every one of those types to render each distinct chart style they imply
    (see that module's docstring). In practice this is usually a
    single-element list per source_id, since pipeline.py's
    dedup-by-catalog-identity step already collapses multiple detections of
    the same catalog identity within one frame down to a single source.

    Designation resolution prefers each anomaly's OWN "mpc_designation" (set
    by anomaly_detector.py straight from the one `source` dict that produced
    that specific classification) over `sources`.catalog_id looked up by
    "_source_id". The latter is NOT always safe: the API resolves
    "_source_id" positionally, so a moving object that happens to pass near
    an already-catalogued star's position can get folded into that SAME
    `sources` row — whose catalog_name/catalog_id may then reflect the star
    (from a different detection, possibly on a different frame entirely),
    not the asteroid actually detected here (real incident, 2026-08-06,
    Vesta_A807_FA test data — see modules/finder_chart.py). Only anomaly
    types without an mpc_designation field at all fall back to the
    sources-table lookup, which is safe in practice since those don't hinge
    on a per-frame moving-object identity the way MPC matches do.

    Best-effort: any exception from the underlying chart update is caught
    and logged, never raised — this must never affect frame processing.

    Returns
    -------
    dict
        source_id -> {anomaly_type: bool}, or {} if there was nothing to
        chart (no anomaly had a resolved source_id) or charting is
        disabled/unavailable.
    """
    if finder_chart is None or not config.CHART_ENABLED:
        if finder_chart is None:
            logger.debug("Finder chart module not available — skipping")
        return {}

    anomaly_types_by_source: dict = {}
    for anomaly in anomalies:
        source_id = anomaly.get("source_id")
        if source_id:
            anomaly_types_by_source.setdefault(source_id, []).append(anomaly.get("anomaly_type"))

    if not anomaly_types_by_source:
        return {}

    designation_by_source: dict = {}
    mpc_designation_by_source: dict = {}
    for anomaly in anomalies:
        source_id = anomaly.get("source_id")
        mpc_designation = anomaly.get("mpc_designation")
        if source_id and mpc_designation and source_id not in mpc_designation_by_source:
            mpc_designation_by_source[source_id] = mpc_designation

    catalog_id_by_source_id = {
        src["_source_id"]: src["catalog_id"]
        for src in sources
        if src.get("_source_id") and src.get("catalog_name") and src.get("catalog_id")
    }

    for source_id in anomaly_types_by_source:
        designation = mpc_designation_by_source.get(source_id) or catalog_id_by_source_id.get(source_id)
        if designation:
            designation_by_source[source_id] = designation

    try:
        chart_results = await generate_charts_for_source_ids(anomaly_types_by_source, designation_by_source)
        for source_id, anomaly_types in anomaly_types_by_source.items():
            source_results = chart_results.get(source_id) or {}
            logger.debug(
                "Finder chart(s) for source_id=%s (%s): %s",
                source_id,
                anomaly_types,
                source_results,
            )
        return chart_results
    except Exception as exc:
        logger.warning(
            "Finder chart batch update failed for %d source(s): %s — continuing",
            len(anomaly_types_by_source),
            exc,
        )
        return {}


# ---------------------------------------------------------------------------
# Public entry point — composes the three stages for one FITS file
# ---------------------------------------------------------------------------


async def run(fits_path: str) -> None:
    """
    Process a single FITS file end-to-end: analyze, detect anomalies,
    generate charts — the composition of the three stages above, still used
    by watcher.py for every file it sees land in FITS_INCOMING.

    Parameters
    ----------
    fits_path:
        Absolute path to the incoming FITS file.
    """
    result = await analyze_frame(fits_path)
    if result is None:
        return

    if result.get("quality_flag") != "OK":
        # QC-failed frame — no sources were ever produced for it, and
        # anomaly detection/chart generation must not run against it (same
        # rule DETECT_ANOMALIES task items follow via
        # detect_anomalies_for_frame_id() below).
        return

    anomaly_frame_meta = {
        "filename": result["basename"],
        "obs_time": result["obs_time"],
        "obs_time_mid": result.get("obs_time_mid"),
        "subtraction_performed": result["subtraction_performed"],
    }

    anomalies = await detect_anomalies_for_frame_data(
        result["frame_id"],
        result["sources"],
        anomaly_frame_meta,
        post_filename=result["filename"],
    )

    await generate_charts_for_anomalies(result["sources"], anomalies)


# ---------------------------------------------------------------------------
# Stage 4 — catalog-match preview (diagnostic tool, not part of the
# ANALYZE/DETECT_ANOMALIES/GENERATE_CHARTS production path)
# ---------------------------------------------------------------------------


async def preview_catalog_match(fits_path: str, task_id: str, item_id: str) -> dict:
    """
    Standalone PREVIEW_CATALOG_MATCH worker entry point. Renders the
    diagnostic image via modules/catalog_preview.py's render() (never
    calling the API itself, never moving/archiving `fits_path`), then
    uploads the resulting PNG to observatory-api via
    POST /tasks/{task_id}/items/{item_id}/chart — the task_item_id-keyed
    counterpart of a source's finder chart (see docs/API.md section 15 and
    observatory-api's SourceChartModel). No local copy of the PNG is kept;
    it lives only in the API's storage once this returns.

    Reuses modules/catalog_matcher/ directly (not a separate copy of the
    matching logic), so repeated frames of the same object/session within
    one task benefit from its on-disk cache exactly like a production
    ANALYZE run would — only the first frame per sky tile actually re-hits
    Gaia/Simbad/2MASS/Pan-STARRS/MPC.

    Parameters
    ----------
    fits_path:
        Path to the FITS file — may still be sitting in FITS_INCOMING, or
        already archived/rejected; never modified, moved, or removed. A bare
        basename (no directory component) is treated as a reference to an
        already-archived frame and resolved against FITS_ARCHIVE first —
        see `_resolve_bare_filename()`.
    task_id, item_id:
        Identify the PREVIEW_CATALOG_MATCH task item this chart belongs to
        — both are required to build the upload URL.

    Returns
    -------
    dict
        {"matched": int, "total": int, "quality_flag": str,
         "chart_uploaded": bool} — `chart_uploaded` is False if rendering
        succeeded but the API upload itself failed (logged by api_client;
        never raises), so the caller can still tell the two apart even
        though neither is treated as a FAILED item on its own — a rendered-
        but-unuploaded chart is a real, if incomplete, result, not nothing.

    Raises
    ------
    RuntimeError
        Propagated from render() if astrometry fails — the caller
        (worker.py) is expected to catch this and report the item FAILED,
        same as any other stage's per-item failure handling.
    """
    if catalog_preview is None:
        raise RuntimeError("modules.catalog_preview is not available")

    fits_path = _resolve_bare_filename(fits_path)
    result = await catalog_preview.render(fits_path)

    chart_uploaded = False
    if api_client is not None:
        chart_uploaded = await api_client.upload_task_item_chart(
            task_id, item_id, result["png_bytes"], style="catalog_preview", frame_count=1,
        )

    return {
        "matched": result["matched"],
        "total": result["total"],
        "quality_flag": result["quality_flag"],
        "chart_uploaded": chart_uploaded,
    }


# ---------------------------------------------------------------------------
# Stage 5 — frame deletion (backs the DELETE_FRAME task type)
# ---------------------------------------------------------------------------


def move_archived_file_to_rejected(filename: str, object_name: str) -> str | None:
    """
    Physically relocate an already-archived frame's file to FITS_REJECTED —
    backs the DELETE_FRAME task type (see worker.py's `_run_delete_frame_task()`).

    Per the file-lifecycle invariant this pipeline maintains: FITS_INCOMING
    holds only unprocessed files, FITS_ARCHIVE holds every processed frame
    regardless of `quality_flag` (see analyze_frame()'s Step 8 — a
    QC-rejected frame is archived exactly like an OK one), and FITS_REJECTED
    is used exclusively by this deletion flow, never by QC rejection itself.
    A registered frame's file is therefore found by
    archive_layout.find_archived() — no need to also search FITS_INCOMING.

    Never deletes the file — only relocates it, so an operator can still
    recover it by hand if a deletion was a mistake. observatory-api is
    responsible for the actual DB-side cascade delete (the frames row +
    its source_observations/frame_sources/anomalies, plus purging any
    source left with zero observations anywhere) once this move is reported
    DONE — see that repo's `TasksController::postItemsProgress()`.

    Returns
    -------
    str | None
        The destination path the file was moved to, or `None` if it could
        not be found at its expected archive location (already moved or
        deleted out-of-band) — the caller (worker.py) treats this as
        best-effort, not fatal: the API's DB-side deletion is the actual
        goal here, and a missing file doesn't block it.
    """
    src_path = archive_layout.find_archived(filename, object_name)
    if src_path is None:
        logger.warning(
            "move_archived_file_to_rejected: %s (object %s) not found in the archive",
            filename, object_name,
        )
        return None

    dest_dir = os.path.join(config.FITS_REJECTED, archive_layout.object_token(object_name))
    os.makedirs(dest_dir, exist_ok=True)
    dest_path = qc._unique_destination(os.path.join(dest_dir, filename))
    shutil.move(src_path, dest_path)
    logger.info("Moved %s to rejected (frame deletion): %s → %s", filename, src_path, dest_path)
    return dest_path


# ---------------------------------------------------------------------------
# Private helpers
# ---------------------------------------------------------------------------


def _resolve_bare_filename(fits_path: str) -> str:
    """
    Resolve a bare filename (no directory component at all) to its actual
    location under FITS_ARCHIVE.

    ANALYZE and PREVIEW_CATALOG_MATCH task items are documented (see
    CLAUDE.md's job-queue table, docs/API.md section 15, and this module's
    own docstrings) as carrying the FULL path to the FITS file — the caller
    that creates the task_item is supposed to know where the file actually
    is. observatory-api's Web\\FramesController::createTask() debug page
    violates that: it builds these task_items straight from an
    already-registered frame's `frames.filename` column, which is a
    basename only (see `_build_frame_payload()` above — the API never
    receives a full path at all). The API can't fix this itself: it has no
    filesystem access to /fits/... whatsoever (see CLAUDE.md's "Architecture:
    Two Repositories") and therefore no way to know FITS_ARCHIVE's actual
    value for this deployment — only this process does, so the fallback has
    to live here rather than on the API side.

    A path that already has a directory component (relative or absolute) is
    returned unchanged — this only kicks in for a bare basename, which is
    unambiguous: a real path is never mistaken for one. The archive is
    searched by archive_layout.find_archived() (first hit wins, duplicates
    logged); no match returns the input unchanged, so the caller's normal
    "file not found" failure still surfaces rather than a confusing
    resolver-internal one.
    """
    if os.path.dirname(fits_path):
        return fits_path

    return archive_layout.find_archived(fits_path) or fits_path


def _apply_filename_object_fallback(header: dict, basename: str) -> str:
    """
    The frame's object name; when the OBJECT header gave none ("_UNKNOWN"),
    the one in its filename (normalizer.extract_object_from_filename()),
    written into *header* (`object_name`, `observation.object`).
    """
    object_name: str = header.get("object_name") or "_UNKNOWN"
    if object_name == "_UNKNOWN" and normalizer is not None:
        extracted = normalizer.extract_object_from_filename(basename)
        if extracted != "_UNKNOWN":
            object_name = extracted
            header["object_name"] = object_name
            observation = header.get("observation")
            if isinstance(observation, dict):
                observation["object"] = object_name
    return object_name


def _object_dir_name(fits_path: str) -> str:
    """The per-object directory name Step 1 will file this frame under."""
    frame_header = fits_header.extract_headers(fits_path)
    if config.NORMALIZE_ENABLED and normalizer is not None:
        frame_header = normalizer.normalize_headers(frame_header)
    return _apply_filename_object_fallback(frame_header, os.path.basename(fits_path))


def _is_8bit_file(fits_path: str) -> bool:
    """`fits_header.is_8bit()` of the file's primary header; False if unreadable."""
    from astropy.io import fits as astropy_fits  # noqa: PLC0415

    try:
        return fits_header.is_8bit(astropy_fits.getheader(fits_path))
    except Exception:
        return False


def _reject_unsupported_frame(fits_path: str, extra: dict) -> bool:
    """
    Move a file that is not a single 2-D exposure to
    `FITS_REJECTED/{object}/UNSUPPORTED_{filename}` and return True.

    Two kinds reach FITS_INCOMING in practice, both from capture software
    that stacks on the fly (ZWO ASIAIR's live stacking, first seen with the
    NGC 7331 set): a debayered colour cube (`NAXIS = 3`), which no module
    here can read as an image, and a stack of N exposures (`STACKCNT` or
    `NCOMBINE` above 1), which would otherwise be registered as one more
    epoch — with N× the depth, an obs_time that is no single moment, and a
    place in the reference archive and the light curves it has no business
    in. Neither is registered or archived.

    Moved rather than left in place, because `watcher.py`'s startup scan
    would otherwise re-submit it on every restart. An unreadable file
    returns False and fails later in the ordinary way.
    """
    from astropy.io import fits as astropy_fits  # noqa: PLC0415

    try:
        header = astropy_fits.getheader(fits_path)
    except Exception:
        return False

    reasons = []
    if header.get("NAXIS", 2) != 2:
        reasons.append(f"NAXIS={header.get('NAXIS')}")
    for key in ("STACKCNT", "NCOMBINE"):
        count = header.get(key)
        if isinstance(count, (int, float)) and not isinstance(count, bool) and count > 1:
            reasons.append(f"{key}={count}")
    if not reasons:
        return False

    dest_dir = os.path.join(config.FITS_REJECTED, _object_dir_name(fits_path))
    os.makedirs(dest_dir, exist_ok=True)
    dest_path = qc._unique_destination(
        os.path.join(dest_dir, f"UNSUPPORTED_{os.path.basename(fits_path)}")
    )
    shutil.move(fits_path, dest_path)
    _cleanup_empty_incoming_parents(fits_path)
    logger.warning(
        "Not a single exposure (%s) — not analysed; moved to %s",
        ", ".join(reasons), dest_path, extra=extra,
    )
    return True


def _convert_cfa_frame(fits_path: str, extra: dict) -> None:
    """
    Replace a Bayer-mosaic frame with its mono 2×2-superpixel version
    (`modules/cfa.py`), keeping the untouched colour original for the operator.

    Nothing downstream understands a colour mosaic (see that module's
    docstring), so this runs before every other step and every module —
    including the ones that later read this frame back out of the archive as
    a subtraction reference or a chart epoch — sees a plain mono frame.

    The original is **copied**, byte for byte and under its own filename, to
    `FITS_RAW_ARCHIVE/{object}/` — the operator's colour source for artistic
    stacking, which this pipeline never renames or writes to afterwards. The
    order makes every failure safe: the conversion is written to a temp file
    first (a failure leaves nothing touched), the raw copy is made and
    size-checked before the original is overwritten, and only then is the
    mono content written over the original path.

    Overwriting the path's content rather than renaming a new file onto it is
    deliberate: it keeps the inode, so neither inotify nor the polling
    observer reports a *new* file there and `watcher.py` never enqueues the
    frame a second time. The price is a non-atomic final write, harmless
    since the raw copy already exists by then.

    A frame that isn't a mosaic — mono, already converted (`CFACONV`), or not
    readable as FITS at all — is left alone; an unreadable one fails later in
    the ordinary way.
    """
    from astropy.io import fits as astropy_fits  # noqa: PLC0415

    try:
        header = astropy_fits.getheader(fits_path)
    except Exception:
        return
    if not cfa.is_cfa(header):
        return

    raw_dir = os.path.join(config.FITS_RAW_ARCHIVE, _object_dir_name(fits_path))
    basename = os.path.basename(fits_path)

    with tempfile.TemporaryDirectory() as tmp_dir:
        mono_path = os.path.join(tmp_dir, basename + ".mono")
        info = cfa.to_superpixel(fits_path, mono_path)

        os.makedirs(raw_dir, exist_ok=True)
        raw_path = qc._unique_destination(os.path.join(raw_dir, basename))
        shutil.copy2(fits_path, raw_path)
        if os.path.getsize(raw_path) != os.path.getsize(fits_path):
            raise OSError(f"raw copy of {fits_path} is incomplete: {raw_path}")

        shutil.copyfile(mono_path, fits_path)

    logger.info(
        "CFA frame (%s) reduced to 2x2 superpixels: %dx%d → %dx%d, "
        "%d saturated block(s); colour original kept at %s",
        info["pattern"], info["native_shape"][1], info["native_shape"][0],
        info["shape"][1], info["shape"][0], info["saturated_blocks"], raw_path,
        extra=extra,
    )


def _dedupe_by_catalog_identity(sources: list, extra: dict) -> list:
    """
    Collapse multiple detections in this frame's source list that resolved
    to the very same catalog identity (catalog_name, catalog_id) into a
    single representative source. See analyze_frame()'s Step 4.5 comment
    for the rationale.

    Sources with no catalog match (catalog_name is None, or catalog_id is
    None) are never merged — every uncatalogued detection is kept as a
    distinct source, since it has no stable identity to deduplicate on.

    When two detections share an identity, prefer the one NOT tagged
    `_from_subtraction` (normal source-extractor detections are typically
    more astrometrically/photometrically precise than a diff-image blob);
    among two of the same kind, prefer the brighter one (higher flux).
    """
    kept_index_by_key: dict[tuple, int] = {}
    deduped: list = []
    n_merged = 0

    for src in sources:
        catalog_name = src.get("catalog_name")
        catalog_id = src.get("catalog_id")
        if catalog_name is None or catalog_id is None:
            deduped.append(src)
            continue

        key = (catalog_name, catalog_id)
        idx = kept_index_by_key.get(key)
        if idx is None:
            kept_index_by_key[key] = len(deduped)
            deduped.append(src)
            continue

        n_merged += 1
        if _prefer_candidate(src, deduped[idx]):
            deduped[idx] = src

    if n_merged:
        logger.info(
            "Deduplicated %d source(s) sharing a catalog identity with "
            "another detection in this frame (%d unique sources remain)",
            n_merged,
            len(deduped),
            extra=extra,
        )

    return deduped


def _dedupe_uncatalogued_subtraction_pair(sources: list, extra: dict) -> list:
    """
    Collapse an uncatalogued source's own normal-extraction detection with
    its own image-subtraction candidate, within this one frame, when both
    refer to the same physical object.

    _dedupe_by_catalog_identity() above only collapses duplicates that share
    a catalog identity (catalog_name, catalog_id) — an uncatalogued object
    has none, so a normal detection and a nearby subtraction candidate of
    the very same object both survive as two separate `sources` entries.
    Each is later posted as its own source_observations row (inflating
    sources.observation_count for one real observation) and independently
    classified by anomaly_detector.py — two anomalies in `anomalies` for
    what is physically one detection (real incident, 2026-08-11,
    C_2020_R4_ATLAS: every frame produced two MOVING_UNKNOWN anomalies,
    positions ~1" apart, one from the ordinary extractor and one from
    modules/subtraction.py).

    Deliberately scoped narrower than a general "merge any two nearby
    uncatalogued sources" — that would risk collapsing two genuinely
    different faint objects sitting close together in a crowded field. This
    only pairs an entry carrying `_from_subtraction=True` with one that
    doesn't, within MATCH_CONE_ARCSEC — exactly the shape this specific bug
    produces — and reuses the same _prefer_candidate() preference already
    used for the catalogued case above (non-subtraction wins; ties broken
    by flux).
    """
    import numpy as np
    from astropy.coordinates import SkyCoord
    import astropy.units as u
    from scipy.spatial import cKDTree

    candidate_positions = [i for i, s in enumerate(sources) if s.get("catalog_name") is None]
    if len(candidate_positions) < 2:
        return sources

    threshold = config.MATCH_CONE_ARCSEC * u.arcsec

    # Neighbours within the cone from a k-d tree over unit vectors, then the
    # same greedy pass as before over them in index order. Comparing every
    # pair through two SkyCoord objects took 16 min on an Ha nebula frame
    # with ~2700 uncatalogued detections (3.6M pairs). The tree radius is the
    # chord of a slightly wider angle; the exact SkyCoord separation still
    # decides, so the result is unchanged.
    # A source without a finite position pairs with nothing (it stays).
    def _coord(value) -> float:
        try:
            return float(value)
        except (TypeError, ValueError):
            return float("nan")

    ra = np.radians([_coord(sources[i].get("ra")) for i in candidate_positions])
    dec = np.radians([_coord(sources[i].get("dec")) for i in candidate_positions])
    finite = np.flatnonzero(np.isfinite(ra) & np.isfinite(dec))
    neighbours: list[list[int]] = [[] for _ in candidate_positions]
    if len(finite) >= 2:
        xyz = np.column_stack((
            np.cos(dec[finite]) * np.cos(ra[finite]), np.cos(dec[finite]) * np.sin(ra[finite]), np.sin(dec[finite]),
        ))
        search_rad = 2.0 * np.sin(min(threshold.to_value(u.rad) * 1.01 + 1e-12, np.pi) / 2.0)
        for row, near in zip(finite, cKDTree(xyz).query_ball_point(xyz, r=search_rad)):
            neighbours[row] = [int(finite[j]) for j in near]

    dropped: set[int] = set()
    n_merged = 0

    for a_pos, idx_a in enumerate(candidate_positions):
        if idx_a in dropped:
            continue
        src_a = sources[idx_a]
        is_sub_a = bool(src_a.get("_from_subtraction"))

        for b_pos in sorted(b for b in neighbours[a_pos] if b > a_pos):
            idx_b = candidate_positions[b_pos]
            if idx_b in dropped:
                continue
            src_b = sources[idx_b]

            # Only pair a subtraction candidate with a non-subtraction
            # detection — two ordinary uncatalogued detections that happen
            # to sit close together are left alone (might be two real faint
            # objects in a crowded field, not a duplicate).
            if is_sub_a == bool(src_b.get("_from_subtraction")):
                continue

            sep = SkyCoord(ra=src_a["ra"] * u.deg, dec=src_a["dec"] * u.deg).separation(
                SkyCoord(ra=src_b["ra"] * u.deg, dec=src_b["dec"] * u.deg)
            )
            if sep >= threshold:
                continue

            n_merged += 1
            if _prefer_candidate(src_b, src_a):
                dropped.add(idx_a)
                break  # src_a lost; stop pairing it against further candidates
            dropped.add(idx_b)

    if n_merged:
        logger.info(
            "Deduplicated %d uncatalogued normal-detection/subtraction-candidate "
            "pair(s) of the same object (%d sources remain)",
            n_merged, len(sources) - len(dropped),
            extra=extra,
        )

    return [s for i, s in enumerate(sources) if i not in dropped]


def _dedupe_unmatched_near_matched(sources: list, extra: dict) -> list:
    """
    Remove uncatalogued sources that sit within MATCH_CONE_ARCSEC of a
    catalogue-matched source in the same frame — these are almost always
    deblending artifacts (sep splitting one elongated/coma-distorted PSF near
    frame edges into two components, one of which lands just outside the
    catalog cone) rather than real distinct objects (real incident, 2026-08-10:
    Vesta frames showed overlapping green+red circles for a single star at the
    edge of the field — the red circle was an UNKNOWN false-positive waiting to
    happen). A matched source at that position already accounts for the star's
    existence, so the duplicate adds no information and would only trigger a
    spurious UNKNOWN anomaly downstream.

    Only suppresses the UNMATCHED duplicate — a matched source is never
    removed, and two unmatched sources near each other are left alone (they
    might genuinely be two faint uncatalogued objects in a crowded field).

    An uncatalogued source carrying `_from_subtraction=True` is exempt. The
    artifact this step guards against is a *deblending* one: sep splitting a
    single distorted PSF into two components in THIS frame's own pixels. A
    subtraction candidate has already been confirmed as a genuine
    pixel-level change against a median stack of the object's own archived
    history by a method that consults no catalog at all — evidence of a
    different and stronger kind than "nothing within 5 arcsec claims it".
    Without the exemption, a supernova or nova flaring in projection within
    MATCH_CONE_ARCSEC of any catalogued star (routine in a dense field, and
    the expected geometry near a known host galaxy) was dropped here —
    before anomaly_detector.py and before POST /frames/{id}/sources, so the
    event was never stored in any form (audit 2026-08-18, finding C6).

    Registration residuals around bright stars, the obvious worry with this
    exemption, are already handled upstream in modules/subtraction.py rather
    than here: it masks everything within SATURATION_MASK_RADIUS_ARCSEC
    (10 arcsec, wider than MATCH_CONE_ARCSEC's 5) of any saturated pixel in
    the new frame or any aligned reference, and rejects near_edge candidates
    outright, so such a residual cannot reach this function to begin with.

    The exemption does not cover a candidate whose nearest matched neighbour
    is an MPC object: that is the mover's own image in the difference image
    (it moved, so the reference stack cannot cancel it), and the change it
    shows is the one the MPC match already accounts for. Kept, it became a
    second, uncatalogued source of the same object — a MOVING_UNKNOWN beside
    every COMET of C/2020 R4 (2026-10-28, 55 frames; its coma makes the
    candidate too diffuse for _dedupe_by_catalog_identity's partner,
    _dedupe_uncatalogued_subtraction_pair, which needs both uncatalogued).
    """
    from astropy.coordinates import SkyCoord
    import astropy.units as u

    matched = [s for s in sources if s.get("catalog_name") is not None]
    if not matched:
        return sources

    matched_coords = SkyCoord(
        ra=[s["ra"] for s in matched] * u.deg,
        dec=[s["dec"] for s in matched] * u.deg,
    )

    threshold = config.MATCH_CONE_ARCSEC * u.arcsec
    kept: list = []
    n_suppressed = 0
    n_exempt_subtraction = 0
    n_mover_images = 0

    for src in sources:
        if src.get("catalog_name") is not None:
            # Matched sources are always kept
            kept.append(src)
            continue

        src_coord = SkyCoord(ra=src["ra"] * u.deg, dec=src["dec"] * u.deg)
        separations = src_coord.separation(matched_coords)
        nearest = int(separations.argmin())
        sep = separations[nearest]
        if sep < threshold:
            if src.get("_from_subtraction") and matched[nearest].get("catalog_name") == "MPC":
                n_mover_images += 1
                continue
            # Pixel-level confirmation outweighs the deblending-artifact
            # risk this step exists to guard against — see the docstring.
            if src.get("_from_subtraction"):
                n_exempt_subtraction += 1
                kept.append(src)
                continue
            n_suppressed += 1
            continue

        kept.append(src)

    if n_suppressed:
        logger.info(
            "Suppressed %d unmatched source(s) within %.1f\" of a matched source "
            "(deblending artifacts) — %d sources remain",
            n_suppressed, config.MATCH_CONE_ARCSEC, len(kept),
            extra=extra,
        )

    if n_mover_images:
        logger.info(
            "Dropped %d subtraction candidate(s) within %.1f\" of an MPC object "
            "— the moving object's own image in the difference image",
            n_mover_images, config.MATCH_CONE_ARCSEC,
            extra=extra,
        )

    if n_exempt_subtraction:
        logger.info(
            "Kept %d uncatalogued subtraction candidate(s) within %.1f\" of a "
            "matched source — confirmed as a pixel-level change against the "
            "reference stack, so not treated as a deblending artifact",
            n_exempt_subtraction, config.MATCH_CONE_ARCSEC,
            extra=extra,
        )

    return kept


def _separation_arcsec(a: dict, b: dict) -> float | None:
    """
    Great-circle separation between two source dicts, in arcsec, or None when
    either lacks a usable position. Haversine, to stay well-behaved near the
    poles — the same formula modules/anomaly_detector/_geometry.py uses, kept
    local here rather than imported across the package boundary.
    """
    try:
        ra1, dec1 = math.radians(float(a["ra"])), math.radians(float(a["dec"]))
        ra2, dec2 = math.radians(float(b["ra"])), math.radians(float(b["dec"]))
    except (KeyError, TypeError, ValueError):
        return None

    h = (
        math.sin((dec2 - dec1) / 2.0) ** 2
        + math.cos(dec1) * math.cos(dec2) * math.sin((ra2 - ra1) / 2.0) ** 2
    )
    return math.degrees(2.0 * math.asin(min(1.0, math.sqrt(h)))) * 3600.0


def _prefer_candidate(candidate: dict, existing: dict) -> bool:
    """
    Return True if `candidate` should replace `existing` as the kept detection.

    The ordinary rule prefers the blind detection over a subtraction
    candidate: for a stationary object both describe the same thing, and the
    blind one is measured on the frame's own pixels rather than on a
    difference image.

    That rule inverts when the two are further apart than
    `MATCH_CONE_ARCSEC`. Only the MPC stage matches within the wide
    `MOVING_CONE_ARCSEC` (120"), so at that separation the pair is a moving
    object and an unrelated star that happened to fall in the same cone —
    and preferring the "ordinary" one substituted the star's position for the
    mover's, in the very record the ephemeris and the track chart are built
    from (audit 2026-08-18, finding M14). Between the two, the subtraction
    candidate is the one that must be the mover: a static star cancels in the
    difference image and never becomes a candidate there at all.
    """
    existing_is_sub = bool(existing.get("_from_subtraction"))
    candidate_is_sub = bool(candidate.get("_from_subtraction"))
    if candidate_is_sub != existing_is_sub:
        separation = _separation_arcsec(candidate, existing)
        if separation is not None and separation > config.MATCH_CONE_ARCSEC:
            logger.info(
                "Dedup: the two detections sharing this identity are %.1f\" apart "
                "— keeping the subtraction candidate, which is the one that can "
                "be the moving object",
                separation,
            )
            return candidate_is_sub  # prefer the subtraction detection
        return existing_is_sub  # prefer the non-subtraction detection
    return (candidate.get("flux") or 0.0) > (existing.get("flux") or 0.0)


# Sequential-exclusive catalog priority order — mirrors the query order
# modules/catalog_matcher/_match.py itself matches sources against (Simbad
# first, then Gaia DR3, 2MASS, Pan-STARRS, MPC last — see that module's
# CLAUDE.md section). Used only by _dedupe_cross_catalog_duplicates() below
# to decide, when the SAME physical object ends up matched under two
# different catalogs within one frame, which entry catalog_matcher.match()
# itself would have kept had it seen both at once.
_CATALOG_PRIORITY: dict[str, int] = {
    "Simbad": 0,
    "Gaia DR3": 1,
    "2MASS": 2,
    "Pan-STARRS": 3,
    "MPC": 4,
}


def _prefer_catalog(candidate: dict, existing: dict) -> bool:
    """
    Return True if `candidate`'s catalog outranks `existing`'s (per
    _CATALOG_PRIORITY) and should replace it as the kept detection. An
    unrecognized catalog_name (should not happen in practice — every value
    modules/catalog_matcher/ ever sets is listed above) ranks lowest rather
    than raising, and ties (same rank — only possible for two unrecognized
    names) fall back to _prefer_candidate()'s non-subtraction/flux rule.
    """
    candidate_rank = _CATALOG_PRIORITY.get(candidate.get("catalog_name"), len(_CATALOG_PRIORITY))
    existing_rank = _CATALOG_PRIORITY.get(existing.get("catalog_name"), len(_CATALOG_PRIORITY))
    if candidate_rank != existing_rank:
        return candidate_rank < existing_rank
    return _prefer_candidate(candidate, existing)


def _dedupe_cross_catalog_duplicates(sources: list, extra: dict) -> list:
    """
    Collapse two catalog-matched detections in this frame that refer to the
    same physical object but were matched to DIFFERENT catalogs.

    _dedupe_by_catalog_identity() (Step 4.5) only collapses duplicates
    sharing the exact same (catalog_name, catalog_id) — it does nothing when
    the same star is matched twice under two different catalog identities.
    This happens because forced_photometry.py (Step 5.6) decides whether a
    Gaia DR3 star or MPC object is "already recovered" purely by checking
    whether ITS OWN catalog_id already appears in `sources` — so a star that
    catalog_matcher.match() (Step 4) already matched to an earlier catalog
    in its sequential-exclusive query order (Simbad → Gaia DR3 → 2MASS →
    Pan-STARRS → MPC — see modules/catalog_matcher/'s CLAUDE.md section)
    looks "not yet recovered" to forced_photometry, which then appends a
    second entry for it under its Gaia DR3 identity, at essentially the same
    position (real incident, 2026-08-12, IC3322A: 16 such Simbad/Gaia DR3
    pairs — separations under 3" — found in a single frame; every bright,
    individually-named star in the field had been registered twice).

    Only two MATCHED sources (catalog_name is not None on both) within
    MATCH_CONE_ARCSEC of each other, from DIFFERENT catalogs, are collapsed
    here — the same catalog+id case is _dedupe_by_catalog_identity()'s job,
    two different objects genuinely catalogued under the SAME catalog are
    left alone (a crowded field can legitimately have two Gaia stars this
    close together), and an uncatalogued source near a matched one is
    _dedupe_unmatched_near_matched()'s job. The surviving entry is whichever
    catalog ranks earlier in _CATALOG_PRIORITY — the one catalog_matcher.match()
    itself would have kept, had both detections reached it as a single
    candidate instead of one arriving later via forced photometry.
    """
    from astropy.coordinates import SkyCoord, search_around_sky
    import astropy.units as u

    candidate_positions = [
        i for i, s in enumerate(sources)
        if s.get("catalog_name") is not None
        and isinstance(s.get("ra"), (int, float)) and math.isfinite(s["ra"])
        and isinstance(s.get("dec"), (int, float)) and math.isfinite(s["dec"])
    ]
    if len(candidate_positions) < 2:
        return sources

    # Every close cross-catalog pair, found once with a k-d tree. This used to
    # build two SkyCoords per pair inside a double loop — ~4M of them for a
    # 2900-source frame, 3.5–8.5 minutes per frame on the deployment host.
    # The search radius is padded slightly and the exact test below is the
    # same `separation() < threshold` as before, so no pair right at the
    # boundary is gained or lost to the tree's chord-distance arithmetic.
    threshold = config.MATCH_CONE_ARCSEC * u.arcsec
    coords = SkyCoord(
        ra=[sources[i]["ra"] for i in candidate_positions] * u.deg,
        dec=[sources[i]["dec"] for i in candidate_positions] * u.deg,
    )
    pos_a, pos_b, seps, _ = search_around_sky(coords, coords, threshold * 1.001)
    neighbours: dict[int, list[int]] = {}
    for a, b, sep in zip(pos_a, pos_b, seps):
        if a >= b or sep >= threshold:
            continue
        idx_a, idx_b = candidate_positions[a], candidate_positions[b]
        if sources[idx_a].get("catalog_name") == sources[idx_b].get("catalog_name"):
            # Same catalog — either the same identity (already
            # _dedupe_by_catalog_identity()'s job, run before this) or two
            # genuinely distinct objects in that catalog. Either way, not
            # this function's concern.
            continue
        neighbours.setdefault(idx_a, []).append(idx_b)

    # The same greedy pass as always, over those pairs only: candidates in
    # source order, each paired against its later neighbours in source order,
    # so which entry of a cluster survives is unchanged.
    dropped: set[int] = set()
    n_merged = 0

    for idx_a in candidate_positions:
        if idx_a in dropped:
            continue
        src_a = sources[idx_a]

        for idx_b in sorted(neighbours.get(idx_a, ())):
            if idx_b in dropped:
                continue

            n_merged += 1
            if _prefer_catalog(sources[idx_b], src_a):
                dropped.add(idx_a)
                break  # src_a lost; stop pairing it against further candidates
            dropped.add(idx_b)

    if n_merged:
        logger.info(
            "Deduplicated %d cross-catalog duplicate(s) of the same object "
            "(e.g. Simbad-matched by normal detection, re-added under Gaia DR3 "
            "by forced photometry) — %d source(s) remain",
            n_merged, len(sources) - len(dropped),
            extra=extra,
        )

    return [s for i, s in enumerate(sources) if i not in dropped]


def _apply_wcs_offset_to_solution(astro_result: dict, sources: list, extra: dict) -> None:
    """
    Carry catalog_matcher's systematic WCS-offset correction over to the
    solution itself, in place.

    match() shifts every source's ra/dec by the offset it measured against
    Gaia (and tags each with `_wcs_offset_ra`/`_wcs_offset_dec`), but the
    solved WCS still maps pixels to the uncorrected sky. Everything after
    matching projects sky positions back to pixels through that WCS —
    photometry's apertures at the corrected source positions, forced
    photometry at true catalog positions — so each aperture would land off
    its star by the whole correction (up to 90″), and the archived header
    would disagree with the stored positions. Shifting CRVAL by the same
    offset makes the WCS agree again: a CRVAL1 change moves every pixel's RA
    by exactly that amount, and a CRVAL2 change of a few tens of arcsec is a
    uniform shift to well below the centroiding noise across a field.
    """
    wcs = astro_result.get("wcs") if astro_result else None
    if wcs is None:
        return
    tagged = next((s for s in sources if "_wcs_offset_ra" in s), None)
    if tagged is None:
        return
    d_ra = float(tagged["_wcs_offset_ra"])
    d_dec = float(tagged["_wcs_offset_dec"])
    if d_ra == 0.0 and d_dec == 0.0:
        return

    corrected = wcs.deepcopy()
    corrected.wcs.crval = [
        (float(corrected.wcs.crval[0]) + d_ra) % 360.0,
        float(corrected.wcs.crval[1]) + d_dec,
    ]
    corrected.wcs.set()
    astro_result["wcs"] = corrected
    if astro_result.get("ra_center") is not None:
        astro_result["ra_center"] = (float(astro_result["ra_center"]) + d_ra) % 360.0
    if astro_result.get("dec_center") is not None:
        astro_result["dec_center"] = float(astro_result["dec_center"]) + d_dec
    logger.info(
        "Solved WCS shifted by the catalog offset dRA=%.2f\" dDec=%.2f\"",
        d_ra * 3600.0, d_dec * 3600.0, extra=extra,
    )


def _write_solved_wcs(fits_path: str, wcs) -> bool:
    """
    Write astap's verified, freshly-solved WCS into fits_path's own header.

    astap runs without ``-update`` (see modules/astrometry/_astap.py), so it never
    writes its solution into the FITS file itself — only into a `.wcs` side
    file that _cleanup_astap_files() below deletes right after this frame's
    processing finishes. If nothing here corrected the header first, the
    archived file would keep whatever WCS it originally arrived with —
    e.g. a capture program's mount-pointing/tracking estimate, not a real
    plate solve — forever. modules/finder_chart.py (and any future code)
    reads WCS straight back out of the archived file's own header when
    rendering a source's history, so every consumer downstream would
    silently re-inherit the same stale-coordinate problem astrometry/_wcs.py was
    just fixed to stop trusting.

    Real incident (2026-08-06, "UGC_6930" test frame): the header's own WCS
    and astap's fresh solve differed by ~178" (astap's own solve log had
    already reported and corrected that same "Mount offset").

    Called right before the archive move, while fits_path is still writable
    at its pre-archive location. Best-effort: any failure is logged and
    returns False — never raises, never blocks the archive move.
    """
    try:
        from astropy.io import fits as astropy_fits  # noqa: PLC0415

        with astropy_fits.open(fits_path, mode="update", output_verify="silentfix") as hdul:
            header = hdul[0].header
            _strip_wcs_representation(header)
            # relax=True: SIP distortion terms are "non-standard" to astropy
            # and silently dropped otherwise — the archived header would
            # carry only the linear part of a wide-field solve.
            header.update(wcs.to_header(relax=True))
        return True
    except Exception as exc:
        logger.warning("Could not write solved WCS into %s: %s", fits_path, exc)
        return False


# The two interchangeable ways FITS can express a pixel-to-world linear
# transform, plus the rotation keyword that predates both. A header is only
# well-defined if it carries one of them.
#
# Matched as INDEXED cards (`CD1_1`, `PC2_1`, `CDELT1`, `CROTA2`, plus an
# optional alternate-WCS suffix letter), never as a bare prefix: `PC` alone
# also matches `PCOUNT`, the structural keyword an extension/random-groups HDU
# carries, which is not a WCS term at all — stripping it corrupts the very
# header this function exists to leave well-defined.
_WCS_LINEAR_CARD_RE = re.compile(
    r"^(?:CD|PC)\d+_\d+[A-Z]?$|^(?:CDELT|CROTA)\d+[A-Z]?$"
)
# SIP distortion terms (`A_ORDER`, `B_2_1`, `AP_0_3`, `A_DMAX`, …): a stale
# set left beside a fresh solve would bend it with the old solve's distortion.
_WCS_SIP_CARD_RE = re.compile(r"^(?:A|B|AP|BP)_(?:ORDER|DMAX|\d+_\d+)$")


def _strip_wcs_representation(header) -> None:
    """
    Remove any existing CD / PC / CDELT / CROTA cards before a fresh WCS is
    written over them.

    `WCS.to_header()` emits a PC+CDELT representation even when the WCS it was
    built from came from a CD matrix, and `header.update()` only sets the keys
    it is given — it does not remove the ones it isn't. An archived file could
    therefore end up carrying the old CD matrix (a capture program's
    mount-pointing estimate) and the new PC+CDELT (astap's real solve) at the
    same time, describing two different transforms at once (audit 2026-08-18,
    finding H17).

    What a reader then does with that is not guaranteed: `modules/astrometry/
    _wcs.py`'s own `_read_wcs()` had to be taught explicitly to strip PC/CDELT
    when CD is present, after astropy multiplied the two together and turned
    0.78"/px into 0.0002"/px (real incident, 2026-08-06). This is the
    symmetric protection on the write side — a file this pipeline archives
    should not need that defence from whoever reads it next.

    CROTA1/2 goes too: it is the pre-CD rotation convention, and a stale copy
    of it alongside a fresh CD matrix is the same ambiguity in older clothes.
    So do SIP distortion terms, which belong to the solve they came with.
    """
    for key in list(header.keys()):
        if not key:
            continue
        if _WCS_LINEAR_CARD_RE.match(key.upper()) or _WCS_SIP_CARD_RE.match(key.upper()):
            try:
                del header[key]
            except KeyError:
                pass


def _write_qc_headers(
    fits_path: str,
    qc_result: dict,
    fwhm_arcsec: float | None = None,
) -> bool:
    """
    Stamp this frame's own QC verdict into its header, right before it is
    archived.

    Since QC-failed frames are archived rather than dropped (see "Why QC-failed
    frames are registered, not dropped"), the per-object archive directory now
    mixes `BLUR`/`TRAIL` frames in with good ones — and
    modules/subtraction.py picks its reference stack out of exactly that
    directory, by recency, with no notion of quality at all. Differencing a
    sharp new frame against a blurred reference leaves the classic ring-shaped
    residual at every star in the field (audit 2026-08-18, finding H10).

    The pipeline has no database access, and the API cannot see the
    observatory's filesystem, so the frame's own header is the only place the
    two can meet: this writes `QCFLAG` and, when it is in arcsec rather than
    raw pixels, `QCFWHM`. Reading them back costs subtraction one header read
    per candidate — no pixel data, no network.

    `fwhm_arcsec` overrides `qc_result`'s own `fwhm_median` and is what
    analyze_frame() passes: the PSF anchor re-converted with the *solved*
    plate scale rather than the one the headers implied (audit 2026-08-18,
    finding M16). Subtraction compares a reference's stamped `QCFWHM`
    against the new frame's own anchor, so stamping the header-scale figure
    would put the two sides of that ratio on different footings. Omitting
    it falls back to `qc_result`'s value, for an ad hoc caller with no
    solve of its own.

    Best-effort, like _write_solved_wcs() above: any failure is logged and
    returns False, never blocking the archive move. A frame archived before
    this existed simply carries neither key, and subtraction treats that as
    "unknown, keep it" rather than excluding it.
    """
    try:
        from astropy.io import fits as astropy_fits  # noqa: PLC0415

        flag = qc_result.get("quality_flag")
        fwhm = fwhm_arcsec
        if fwhm is None:
            fwhm = (
                qc_result.get("fwhm_median")
                if qc_result.get("fwhm_unit") == "arcsec"
                else None
            )

        if flag is None and fwhm is None:
            return False

        with astropy_fits.open(fits_path, mode="update", output_verify="silentfix") as hdul:
            header = hdul[0].header
            if flag is not None:
                header["QCFLAG"] = (str(flag), "observatory-pipeline QC verdict")
            if fwhm is not None:
                header["QCFWHM"] = (float(fwhm), "observatory-pipeline median FWHM [arcsec]")
        return True
    except Exception as exc:
        logger.warning("Could not write QC headers into %s: %s", fits_path, exc)
        return False


def _cleanup_astap_files(fits_path: str) -> None:
    """
    Remove temporary files created by astap plate solver.

    Astap creates .ini and .wcs files alongside the FITS file during
    plate solving. This function removes them after processing is complete.

    Parameters
    ----------
    fits_path:
        Original path to the FITS file (before it was moved to archive).
    """
    base_path = os.path.splitext(fits_path)[0]
    extensions = (".ini", ".wcs")

    for ext in extensions:
        temp_file = base_path + ext
        try:
            if os.path.exists(temp_file):
                os.remove(temp_file)
                logger.debug("Removed astap temp file: %s", temp_file)
        except OSError as exc:
            logger.warning("Failed to remove astap temp file %s: %s", temp_file, exc)


def _compute_pointing_error(header: dict, astro_result: dict) -> dict:
    """
    Quantify the mount's pointing error for this frame: the angular distance
    between where the telescope itself reported it was pointed (``RA``/``DEC``
    or ``OBJCTRA``/``OBJCTDEC`` FITS header keywords — read by
    fits_header.extract_headers() as ``header["ra"]``/``header["dec"]`` before
    anything in this pipeline touches the file) and where astrometry.solve()
    actually found the frame centred via a real plate solve
    (``astro_result["ra_center"]``/``["dec_center"]``, from astap's own
    verified ``.wcs`` file — see modules/astrometry/_wcs.py).

    This is the same discrepancy astap already reports for every solve in its
    own log/`.wcs` comment (e.g. "Mount offset RA=-0.2', DEC=-2.9'" — see
    that module's UGC_6930 real-incident docstring) — computed here from the
    two positions this function already has in hand, so it can be persisted
    per frame (docs/API.md §1) instead of only ever appearing in a throwaway
    astap log line.

    Returns a dict with all three fields ``None`` together whenever either
    position is unavailable — no mount-reported target at all (header ra/dec
    missing, e.g. a capture program that never writes RA/DEC/OBJCTRA/OBJCTDEC),
    or astrometry never solved this frame (QC-rejected before step 6, or astap
    itself failed) so there is nothing to compare the mount's report against.

    Caveat (not handled here): a capture program that writes OBJCTRA/OBJCTDEC
    in the mount's current-epoch (JNow) frame rather than J2000/ICRS would
    show a spurious few-arcmin "error" from precession/nutation alone, not a
    real pointing error — this assumes, like the rest of this codebase, that
    header RA/Dec is J2000 (the near-universal convention for ASCOM/INDI-based
    capture software).
    """
    ra_mount = header.get("ra")
    dec_mount = header.get("dec")
    ra_solved = astro_result.get("ra_center")
    dec_solved = astro_result.get("dec_center")

    if ra_mount is None or dec_mount is None or ra_solved is None or dec_solved is None:
        return {
            "pointing_error_arcsec": None,
            "pointing_error_ra_arcsec": None,
            "pointing_error_dec_arcsec": None,
        }

    import math  # noqa: PLC0415
    from astropy.coordinates import SkyCoord  # noqa: PLC0415
    import astropy.units as u  # noqa: PLC0415

    mount_coord = SkyCoord(ra=ra_mount * u.deg, dec=dec_mount * u.deg)
    solved_coord = SkyCoord(ra=ra_solved * u.deg, dec=dec_solved * u.deg)
    total_arcsec = float(mount_coord.separation(solved_coord).arcsec)

    # Signed RA/Dec components, purely for diagnosing the *direction* of the
    # offset (e.g. a systematic polar-alignment drift) rather than just its
    # magnitude — this small-angle decomposition, not the true great-circle
    # separation above, is what's reported as pointing_error_{ra,dec}_arcsec.
    # The RA delta is wrapped into (-180, 180] degrees first so a solved
    # position landing just the other side of the 0h/24h boundary from the
    # mount's report reads as a small signed offset instead of a ~360deg one.
    delta_ra_deg = (ra_solved - ra_mount + 180.0) % 360.0 - 180.0
    delta_ra_arcsec = delta_ra_deg * 3600.0 * math.cos(math.radians(dec_mount))
    delta_dec_arcsec = (dec_solved - dec_mount) * 3600.0

    return {
        "pointing_error_arcsec": total_arcsec,
        "pointing_error_ra_arcsec": delta_ra_arcsec,
        "pointing_error_dec_arcsec": delta_dec_arcsec,
    }


# Catalogs in matching order — the order a frame's catalog issues are listed in.
_CATALOG_ORDER = ("Simbad", "Gaia DR3", "2MASS", "Pan-STARRS", "MPC")


def _processing_report(
    *,
    quality_flag: str | None,
    astro_result: dict,
    catalog_status: dict[str, str],
    calibration: str | None,
    sources: list[dict],
    subtraction_info: dict,
    step_errors: list[str],
) -> dict:
    """
    The frame record's `processing` block (POST /frames, docs/API.md): what
    the analysis came to beyond QC, so the operator can find a frame that was
    analysed incompletely — a catalog that did not answer, no plate solve, no
    zero point — and re-run ANALYZE on it. Every one of these is caught and
    logged; the frame otherwise looks like any other.

    `status`:
      - ``SKIPPED``  — QC rejected the frame; nothing past QC ran (by design).
      - ``FAILED``   — QC passed but astrometry gave nothing (astap found no
        solution, or the solved frame could not be read): no sources at all.
      - ``DEGRADED`` — solved, but something on the way failed (`issues`).
      - ``OK``       — everything ran.

    `issues` are stable codes, in the order the steps run:
    ``astrometry_failed``, ``no_sources`` (solved, but nothing extracted),
    ``catalog_failed:<catalog>`` (the query got no answer, e.g.
    ``catalog_failed:Gaia DR3``), ``catalog_error:<catalog>`` (it answered, but
    matching against it raised), ``calibration_failed`` (a broadband frame got
    no zero point BECAUSE Gaia or photometry failed — a re-run can fix it), and
    ``<step>_error`` for a step that raised (``solve_check`` — Gaia did not
    answer while the plate solve was being checked against it, ``subtraction``,
    ``catalog_matching``, ``photometry``, ``forced_photometry``). Not issues
    (reported, but a re-run changes nothing): a catalog switched off or not
    covering the field, a narrowband/8-bit frame left uncalibrated on purpose,
    a field with too few usable Gaia references for a zero point, subtraction
    with too few reference frames.
    """
    if quality_flag != "OK":
        return {
            "status": "SKIPPED",
            "issues": [],
            "astrometry_solved": None,
            "catalogs": {},
            "calibration": None,
            "zero_point": None,
            "zero_point_err": None,
            "subtraction_performed": None,
            "subtraction_reference_count": None,
        }

    solved = bool(astro_result)
    issues: list[str] = []
    if not solved:
        issues.append("astrometry_failed")
    elif not sources:
        issues.append("no_sources")
    known = [c for c in _CATALOG_ORDER if c in catalog_status]
    known += sorted(c for c in catalog_status if c not in _CATALOG_ORDER)
    for c in known:
        if catalog_status[c] == "failed":
            issues.append(f"catalog_failed:{c}")
        elif catalog_status[c] == "error":
            issues.append(f"catalog_error:{c}")
    # No zero point is only worth a re-run when something that a re-run can
    # fix caused it: Gaia (the only reference catalog) or the step itself. A
    # sparse field with too few usable references stays uncalibrated forever.
    if calibration == "failed" and (
        catalog_status.get("Gaia DR3") in ("failed", "error")
        or {"catalog_matching", "photometry"} & set(step_errors)
    ):
        issues.append("calibration_failed")
    issues += [f"{step}_error" for step in step_errors]

    zero_point = next((s.get("zero_point") for s in sources if s.get("zero_point") is not None), None)
    zero_point_err = next(
        (s.get("zero_point_err") for s in sources if s.get("zero_point_err") is not None), None,
    )

    return {
        "status": "FAILED" if not solved else ("DEGRADED" if issues else "OK"),
        "issues": issues,
        "astrometry_solved": solved,
        "catalogs": {c: catalog_status[c] for c in known},
        "calibration": calibration,
        "zero_point": zero_point,
        "zero_point_err": zero_point_err,
        "subtraction_performed": bool(subtraction_info.get("performed")) if solved else None,
        "subtraction_reference_count": (
            int(subtraction_info.get("reference_frame_count") or 0) if solved else None
        ),
    }


def _build_frame_payload(
    fits_path: str,
    header: dict,
    qc_result: dict,
    astro_result: dict,
    *,
    filename: str,
    processing: dict | None = None,
) -> dict:
    """
    Assemble the POST /frames request body from module outputs.

    The structure matches the POST /frames API payload defined in docs/API.md,
    with nested sub-dicts for observation, instrument, sensor, observer, software, and qc.

    If normalization is enabled, all values in header are already normalized.
    """
    # Get fov_deg from astrometry, or calculate from FITS headers as fallback
    fov_deg = astro_result.get("fov_deg")
    if fov_deg is None:
        fov_deg = _calculate_fov_from_headers(header)

    pointing_error = _compute_pointing_error(header, astro_result)

    return {
        "filename": filename,
        "obs_time": header.get("obs_time"),
        "ra_center": astro_result.get("ra_center") or header.get("ra"),
        "dec_center": astro_result.get("dec_center") or header.get("dec"),
        "fov_deg": fov_deg,
        # None whenever astrometry.solve() never ran (e.g. QC-rejected before
        # step 6, or astap itself failed) or its own WCS round-trip failed —
        # the API stores this as nullable (see docs/API.md §1). Only ever
        # comes from a freshly solved WCS, never from header.get("..."): an
        # unsolved frame has no trustworthy orientation to report at all.
        "position_angle_deg": astro_result.get("position_angle_deg"),
        # Mount pointing error vs. this frame's real plate solve — see
        # _compute_pointing_error() above. Sent on every analysis, including
        # a re-analysis of an already-registered frame; the API is expected
        # to keep the FIRST value it ever stored for a given frame rather
        # than overwrite it on re-analysis (a re-solve of the same archived
        # file reports substantially the same mount error every time anyway,
        # but the mount's *own* pointing behavior at capture time is what
        # this is meant to characterize, not this particular re-run).
        "pointing_error_arcsec": pointing_error["pointing_error_arcsec"],
        "pointing_error_ra_arcsec": pointing_error["pointing_error_ra_arcsec"],
        "pointing_error_dec_arcsec": pointing_error["pointing_error_dec_arcsec"],
        "quality_flag": qc_result.get("quality_flag"),
        "observation": header.get("observation", {}),
        "instrument": header.get("instrument", {}),
        "sensor": header.get("sensor", {}),
        "observer": header.get("observer", {}),
        "software": header.get("software", {}),
        "qc": {
            "fwhm_median":    qc_result.get("fwhm_median"),
            "elongation":     qc_result.get("elongation_median"),
            "snr_median":     qc_result.get("snr_median"),
            "sky_background": qc_result.get("sky_background"),
            "star_count":     qc_result.get("star_count"),
        },
        # See _processing_report(). Optional on the wire: an API older than
        # 1.6.0 ignores it.
        "processing": processing,
    }


def _calculate_fov_from_headers(header: dict) -> float | None:
    """
    Calculate field of view (in degrees) from FITS header information.

    Uses pixel size from headers if available (XPIXSZ keyword), otherwise
    falls back to a reasonable default for modern CMOS cameras (3.76µm).

    Returns the FOV of the longer axis in degrees, or None if calculation fails.
    """
    sensor = header.get("sensor", {})
    instrument = header.get("instrument", {})

    width_px = sensor.get("width_px")
    height_px = sensor.get("height_px")

    if width_px is None or height_px is None:
        logger.debug("Cannot calculate FOV: missing image dimensions")
        return None

    focal_length_mm = instrument.get("focal_length_mm")

    if focal_length_mm is None or focal_length_mm <= 0:
        logger.debug("Cannot calculate FOV: missing or invalid focal_length_mm")
        return None

    # Get pixel size from header, or use default
    pixel_size_um = sensor.get("pixel_size_um")
    if pixel_size_um is None or pixel_size_um <= 0:
        # Use a reasonable default for modern CMOS cameras
        # Common values: 3.76µm (ASI294/IMX294), 2.9µm (ASI533)
        pixel_size_um = 3.76
        logger.debug("Using default pixel size: %.2f µm", pixel_size_um)

    # Account for binning if present
    binning_x = sensor.get("binning_x") or 1
    binning_y = sensor.get("binning_y") or 1
    effective_pixel_size_um = pixel_size_um * max(binning_x, binning_y)

    # Calculate plate scale in arcsec/pixel
    # plate_scale = 206265 * pixel_size_mm / focal_length_mm
    # 206265 is the conversion factor from radians to arcseconds. Bug fixed
    # 2026-08-12: this used to read "206.265" — a leftover from a variant of
    # this formula that takes pixel_size directly in µm (no mm conversion).
    # Combined with the explicit /1000.0 below (which DOES convert to mm),
    # that applied the µm→mm conversion twice, under-estimating fov_deg by
    # exactly 1000x. Real incident: 24 IC3322A frames (2021-04-11/04-20
    # sessions) all registered with fov_deg=0.00101372 instead of ~1.01 —
    # every one of them had astrometry.solve() fail entirely (astap's narrow
    # header-based search window couldn't handle a ~10° mount-pointing
    # offset — see ASTAP_RETRY_WIDE_SEARCH in config.py) and fell back to
    # this function.
    pixel_size_mm = effective_pixel_size_um / 1000.0
    plate_scale_arcsec = 206265 * pixel_size_mm / focal_length_mm

    # Calculate FOV for both axes
    fov_x_arcsec = width_px * plate_scale_arcsec
    fov_y_arcsec = height_px * plate_scale_arcsec

    # Return the larger FOV (longest axis) in degrees
    fov_max_arcsec = max(fov_x_arcsec, fov_y_arcsec)
    fov_deg = fov_max_arcsec / 3600.0

    logger.debug(
        "Calculated FOV from headers: %.3f deg (plate_scale=%.2f arcsec/px, "
        "pixel=%.2fµm, binning=%dx%d, focal=%dmm)",
        fov_deg,
        plate_scale_arcsec,
        pixel_size_um,
        binning_x,
        binning_y,
        focal_length_mm,
    )

    return fov_deg
