"""
modules/catalog_preview.py — visual diagnostic for catalog-matching quality.

The single public entry point is:

    await catalog_preview.render(fits_path: str) -> dict

Runs a FITS frame through the real pipeline steps up to catalog matching
(qc -> astrometry -> subtraction -> catalog_matcher), WITHOUT any API calls
or file moves — this never registers a frame, never archives/rejects the
input file, and never touches fits_path itself — then renders every
detected source (sources_all — the loose filter catalog_matcher/
anomaly_detector actually use) as a circle on the frame:
  - Green circle + label "CatalogName: id" for a matched source
  - Red circle, no label, for an unmatched source

If the frame's own QC (qc.analyze()) already rejected it, none of the above
runs at all — astrometry/subtraction/catalog matching are skipped (a BLUR/
TRAIL frame frequently can't even be plate-solved), and the PNG is just the
raw stretched frame with no markers, annotated with the QC numbers that
explain the rejection. This mirrors pipeline.py's own analyze_frame(): a
QC-failed frame never reaches source detection, so there is nothing to
circle here either.

Circles are drawn at each source's ORIGINALLY DETECTED (ra, dec) — i.e.
before catalog_matcher's WCS-offset correction shifts source["ra"]/["dec"]
in-place for cross-matching purposes — so they line up with what's actually
visible on this frame's own pixel data.

Nothing here writes a file that outlives this call: the PNG is rendered
straight into an in-memory buffer and returned as bytes (the caller — see
pipeline.preview_catalog_match() — uploads it to observatory-api, which is
where it actually lives), and astap's .ini/.wcs/.log side files (written via
astrometry.solve()'s `output_base`) land in a throwaway temporary directory
that's removed before this function returns, regardless of success or
failure. There is deliberately no "save a copy locally" option — the
PREVIEW_CATALOG_MATCH task type's whole point is a result you look at via
the API, not a local file to go hunt for on the observatory server.

Backs the PREVIEW_CATALOG_MATCH task type (see pipeline.preview_catalog_match()
and worker.py). Calling modules/catalog_matcher/ directly (not a separate
copy of the matching logic) means repeated frames of the same object/session
benefit from its on-disk cache exactly the same way a production ANALYZE run
would — re-running this on many frames of one field re-hits Gaia/Simbad/
2MASS/Pan-STARRS/MPC only for the first one per sky tile, not every frame.
"""
from __future__ import annotations

import io
import logging
import os
import tempfile

import matplotlib
matplotlib.use("Agg")  # headless: no display available (or wanted) on the observatory server
import matplotlib.pyplot as plt
import numpy as np
from astropy.coordinates import SkyCoord
from astropy.io import fits
from astropy.visualization import AsinhStretch, ImageNormalize, ZScaleInterval

import config
from modules import archive_layout, astrometry, catalog_matcher, cfa, normalizer, qc, subtraction
from modules.fits_header import extract_headers

logger = logging.getLogger(__name__)


def _stretch(data: np.ndarray) -> np.ndarray:
    vmin, vmax = ZScaleInterval().get_limits(data)
    return ImageNormalize(vmin=vmin, vmax=vmax, stretch=AsinhStretch())(data)


async def render(fits_path: str) -> dict:
    """
    Render a catalog-match diagnostic PNG for one FITS frame.

    Parameters
    ----------
    fits_path:
        Path to the FITS file. Never modified, moved, or removed — safe to
        point at a file still sitting in FITS_INCOMING, or an already
        archived/rejected one.

    Returns
    -------
    dict
        {"png_bytes": bytes, "matched": int, "total": int,
         "quality_flag": str} — `matched`/`total` are the diagnostic's
        headline numbers (also captioned on the image itself). Both are 0
        when the frame's own QC rejected it (no detection/matching ever
        ran — see module docstring).

    Raises
    ------
    RuntimeError
        If astrometry.solve() fails to produce a WCS solution — there's no
        useful image to render circles onto without one. The caller (see
        pipeline.preview_catalog_match()) is expected to catch this and
        report the item as FAILED, same as any other stage's per-item
        failure handling. Never raised for a QC-rejected frame, since
        astrometry is never attempted for one.
    """
    # A Bayer mosaic is analysed the way pipeline.analyze_frame() would
    # analyse it — as its mono superpixel version (modules/cfa.py) — but
    # converted into a throwaway copy, since this module never touches its
    # input. Same basename, so the rendered title is unchanged.
    try:
        is_mosaic = cfa.is_cfa(fits.getheader(fits_path))
    except Exception:
        is_mosaic = False
    if not is_mosaic:
        return await _render(fits_path)

    with tempfile.TemporaryDirectory(prefix="catalog_preview_cfa_") as tmp_dir:
        mono_path = os.path.join(tmp_dir, os.path.basename(fits_path))
        cfa.to_superpixel(fits_path, mono_path)
        return await _render(mono_path)


async def _render(fits_path: str) -> dict:
    """`render()`'s body, for a frame that is already mono."""
    filename = os.path.basename(fits_path)
    extra = {"fits_filename": filename}

    with fits.open(fits_path) as hdul:
        header = hdul[0].header
        obs_time = header.get("DATE-OBS", "")

    # Object and filter exactly as analyze_frame() files the frame
    # (normalized, e.g. "M 51" → "M51", "Luminance" → "L"), so subtraction
    # looks for references in the directory and filter they are archived
    # under.
    frame_header = extract_headers(fits_path)
    if config.NORMALIZE_ENABLED:
        frame_header = normalizer.normalize_headers(frame_header)
    object_name = frame_header.get("object_name") or archive_layout.UNKNOWN
    if object_name == archive_layout.UNKNOWN:
        # analyze_frame()'s own fallback for a frame without OBJECT.
        object_name = normalizer.extract_object_from_filename(filename)
    filter_name = (frame_header.get("observation") or {}).get("filter")

    # move_on_reject=False: this module must never touch the input frame —
    # qc.analyze() otherwise moves a non-OK frame to FITS_REJECTED itself,
    # on its own, before returning. This is a read-only diagnostic tool, not
    # part of the QC accept/reject pipeline (see git log for the incident
    # that established this convention).
    qc_result = await qc.analyze(fits_path, move_on_reject=False)
    quality_flag = qc_result.get("quality_flag", "BAD")
    logger.info(
        "QC: flag=%s fwhm=%s elongation=%s stars=%s",
        quality_flag,
        qc_result.get("fwhm_median"),
        qc_result.get("elongation_median"),
        qc_result.get("star_count"),
        extra=extra,
    )

    if quality_flag != "OK":
        # QC already rejected this frame — astrometry/subtraction/catalog
        # matching would either fail outright (a BLUR/TRAIL frame is
        # frequently one astap can't plate-solve at all) or produce nothing
        # meaningful. Render the raw frame (same zscale/asinh stretch) with
        # no source markers, annotated with the QC numbers that explain the
        # rejection — a "why was this rejected" quick look, not a
        # catalog-match diagnostic.
        with fits.open(fits_path) as hdul:
            data = hdul[0].data.astype(np.float32)

        fig, ax = plt.subplots(figsize=(14, 11), dpi=130)
        try:
            ax.imshow(_stretch(data), cmap="gray", origin="lower")
            ax.set_title(
                f"{filename}\n"
                f"QC REJECTED: {quality_flag}\n"
                f"fwhm={qc_result.get('fwhm_median')} elongation={qc_result.get('elongation_median')} "
                f"sky_background={qc_result.get('sky_background')} stars={qc_result.get('star_count')}",
                fontsize=10,
            )
            ax.set_xticks([])
            ax.set_yticks([])
            fig.tight_layout()

            buf = io.BytesIO()
            fig.savefig(buf, format="png")
            png_bytes = buf.getvalue()
        finally:
            plt.close(fig)

        logger.info(
            "Rendered QC-reject diagnostic PNG (%d bytes) for %s (flag=%s)",
            len(png_bytes), filename, quality_flag,
            extra=extra,
        )

        return {
            "png_bytes": png_bytes,
            "matched": 0,
            "total": 0,
            "quality_flag": quality_flag,
        }

    # astap's .ini/.wcs/.log side files need SOME directory to land in
    # (output_base below) — a throwaway temp dir that's removed on the way
    # out, success or failure, rather than anywhere inside the repo/archive.
    with tempfile.TemporaryDirectory(prefix="catalog_preview_") as scratch_dir:
        output_base = os.path.join(scratch_dir, os.path.splitext(filename)[0])
        # The pixel figure is what travels: solve() converts it with the
        # scale it actually solves for, rather than the one qc.analyze()
        # inferred from the headers (audit 2026-08-18, finding M16). The
        # arcsec figure is only a fallback, and only when qc.analyze()
        # really did report arcsec — passing a raw pixel count through as
        # if it were arcsec is exactly the corruption M16 is about.
        astro = await astrometry.solve(
            fits_path,
            psf_fwhm_arcsec=(
                qc_result.get("fwhm_median")
                if qc_result.get("fwhm_unit") == "arcsec"
                else None
            ),
            psf_fwhm_px=qc_result.get("fwhm_median_px"),
            output_base=output_base,
            gaia_lookup=catalog_matcher.get_gaia_stars_or_raise,
        )
        if not astro:
            raise RuntimeError(f"Astrometry failed for {filename} — no WCS solution to render against")

        logger.info(
            "Astrometry: center=(%.5f, %.5f) fov=%.4f sources=%d sources_all=%d",
            astro["ra_center"], astro["dec_center"], astro["fov_deg"],
            len(astro["sources"]), len(astro["sources_all"]),
            extra=extra,
        )

        sources = list(astro["sources_all"])  # loose filter, same list catalog_matcher/anomaly_detector use

        archive_dir = archive_layout.object_dir(object_name)
        try:
            sub_result = await subtraction.run(fits_path, archive_dir, filter_name, wcs=astro.get("wcs"))
            logger.info(
                "Subtraction: performed=%s reference_frame_count=%d candidates=%d",
                sub_result.get("performed"),
                sub_result.get("reference_frame_count", 0),
                len(sub_result.get("candidates", [])),
                extra=extra,
            )
            for c in sub_result.get("candidates", []):
                c["_from_subtraction"] = True
                sources.append(c)
        except Exception as exc:
            logger.warning("Subtraction skipped/failed: %s", exc, extra=extra)

        frame_meta = {
            "filename": filename,
            "ra_center": astro["ra_center"],
            "dec_center": astro["dec_center"],
            "fov_deg": astro["fov_deg"],
            "obs_time": obs_time,
        }

        # catalog_matcher.match() shifts source["ra"]/["dec"] in-place by the
        # computed WCS-offset correction (needed for cross-matching against
        # catalogs) — keep the ORIGINAL detected position for plotting, since
        # this frame's own pixel WCS was never changed and circles must line
        # up with what's actually visible on THIS image, not the
        # Gaia-corrected sky position.
        for s in sources:
            s["_plot_ra"], s["_plot_dec"] = s["ra"], s["dec"]

        sources = await catalog_matcher.match(sources, frame_meta)

        # Collapse sources sharing the same (catalog_name, catalog_id) into
        # one — same dedup step pipeline.py applies (Step 8.5). Without this,
        # a subtraction candidate at the same position as a main-extraction
        # source both match the same catalog star and render as two overlapping
        # green circles with identical labels (user-reported, 2026-08-10).
        from pipeline import _dedupe_by_catalog_identity, _dedupe_unmatched_near_matched
        sources = _dedupe_by_catalog_identity(sources, extra)
        # Suppress unmatched sources sitting on top of matched ones
        # (deblending artifacts near frame edges).
        sources = _dedupe_unmatched_near_matched(sources, extra)

        n_matched = sum(1 for s in sources if s.get("catalog_name"))
        logger.info("Catalog matching: matched=%d/%d", n_matched, len(sources), extra=extra)

        # ------------------------------------------------------------------
        # Render
        # ------------------------------------------------------------------
        # Must reuse astro["wcs"] — the WCS astrometry.solve() actually used
        # to derive every source's ra/dec (astap's own fresh .wcs sidecar,
        # preferred over the file's own header). Re-reading
        # WCS(hdul[0].header) here instead would re-derive it from
        # fits_path's own (never rewritten — this module must never touch
        # its input) header, which can disagree with astro["wcs"] — sources
        # would still MATCH correctly (matching happens in sky coordinates),
        # but every circle would be plotted off the actual star, since
        # world_to_pixel() would be going through a different WCS than the
        # one that produced _plot_ra/_plot_dec.
        with fits.open(fits_path) as hdul:
            data = hdul[0].data.astype(np.float32)
        wcs = astro["wcs"]

        fig, ax = plt.subplots(figsize=(14, 11), dpi=130)
        try:
            ax.imshow(_stretch(data), cmap="gray", origin="lower")

            for s in sources:
                x, y = wcs.world_to_pixel(SkyCoord(ra=s["_plot_ra"], dec=s["_plot_dec"], unit="deg"))
                matched = s.get("catalog_name") is not None
                color = "#40ff40" if matched else "#ff4040"
                ax.add_patch(plt.Circle((float(x), float(y)), radius=14, edgecolor=color, facecolor="none", linewidth=1.2))
                if matched:
                    label = f'{s["catalog_name"]}:{s.get("catalog_id", "")}'
                    ax.annotate(label, (float(x), float(y)), xytext=(float(x) + 16, float(y) + 16),
                                color=color, fontsize=6)

            ax.set_title(
                f"{filename}\nmatched={n_matched}/{len(sources)}  "
                f"(green=matched, red=unmatched)", fontsize=10,
            )
            ax.set_xticks([])
            ax.set_yticks([])
            fig.tight_layout()

            buf = io.BytesIO()
            fig.savefig(buf, format="png")
            png_bytes = buf.getvalue()
        finally:
            # Unlike a one-shot CLI script (whose process exit reclaims this
            # either way), this module runs inside worker.py's long-lived
            # process across many files/tasks — leaving figures open would
            # leak memory for as long as the worker keeps running.
            plt.close(fig)

    # `scratch_dir` (and every astap side file in it) is already gone by
    # this point — the `with tempfile.TemporaryDirectory()` block above
    # exited, success or failure, on the way to getting here.

    logger.info("Rendered diagnostic PNG (%d bytes) for %s", len(png_bytes), filename, extra=extra)

    return {
        "png_bytes": png_bytes,
        "matched": n_matched,
        "total": len(sources),
        "quality_flag": quality_flag,
    }
