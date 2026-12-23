"""
modules/astrometry/_gaia_check.py — Is this solve right, and does astap have
a better one?

Internal helper only — not part of this package's public surface.

astap's distortion (SIP) fit depends on which stars it is given, and no single
option set is right for every frame: on 255 frames whose solve changed with the
star count (December 2026), 1000 stars beat the default 500 on 102 and lost on
62, two of them ruined. A wrong fit leaves the centre right and the outer field
tens of arcsec off, so nothing in the WCS itself gives it away.

Gaia does: the share of the frame's bright round detections that land on a Gaia
star. A solve with a high share is kept as it is; for a low one the
alternatives are solved too and the best share wins. A low share alone proves
nothing (a globular cluster, a frame full of noise) — then the alternatives
score the same and the first solve stays.
"""

from __future__ import annotations

import asyncio
import logging
import os
import tempfile
from collections.abc import Callable

import numpy as np
from astropy.wcs import WCS

import config

from ._astap import ALTERNATIVE_ARGS, run_alternative
from ._wcs import _read_wcs

logger = logging.getLogger(__name__)

# (ra_center, dec_center, fov_deg) -> Gaia stars as dicts with ra/dec
GaiaLookup = Callable[[float, float, float], list[dict]]

_MATCH_ARCSEC = 3.0          # detection-to-Gaia distance that counts as a match …
_MATCH_PX = 1.5              # … or this many pixels, whichever is larger (coarse scales)
_MAX_DETECTIONS = 1500       # brightest detections used
_MIN_DETECTIONS = 20         # fewer say nothing about a solve


def _unit_vectors(ra_deg: np.ndarray, dec_deg: np.ndarray) -> np.ndarray:
    ra, dec = np.radians(ra_deg), np.radians(dec_deg)
    return np.column_stack([np.cos(dec) * np.cos(ra), np.cos(dec) * np.sin(ra), np.sin(dec)])


def _matched_share(wcs: WCS, xy: np.ndarray, gaia_tree, radius: float) -> float:
    """Share of the pixel positions ``xy`` that ``wcs`` puts on a Gaia star."""
    sky = wcs.all_pix2world(xy, 0)
    good = np.isfinite(sky).all(axis=1)
    if not good.any():
        return 0.0
    distance, _ = gaia_tree.query(_unit_vectors(sky[good, 0], sky[good, 1]))
    return float(np.count_nonzero(distance <= radius) / len(xy))


async def better_solution(
    fits_path: str,
    wcs: WCS,
    ra_center: float,
    dec_center: float,
    fov_deg: float,
    pixel_scale_arcsec: float,
    detections: list[dict],
    gaia_lookup: GaiaLookup,
) -> WCS | None:
    """
    A WCS that fits Gaia clearly better than ``wcs``, or None to keep ``wcs``.

    ``detections`` is ``sources_all`` (``_x``/``_y`` are 0-based pixels). Never
    raises: without Gaia, or on any error, the first solve stands.
    """
    fits_filename = os.path.basename(fits_path)
    try:
        stars = sorted(
            (
                s for s in detections
                if s.get("_x") is not None and s["elongation"] < config.STAR_ELONGATION_MAX
            ),
            key=lambda s: s["flux"], reverse=True,
        )[:_MAX_DETECTIONS]
        if len(stars) < _MIN_DETECTIONS:
            return None

        gaia = await asyncio.to_thread(gaia_lookup, ra_center, dec_center, fov_deg)
        if not gaia:
            return None

        from scipy.spatial import cKDTree
        tree = cKDTree(_unit_vectors(
            np.array([g["ra"] for g in gaia], dtype=float),
            np.array([g["dec"] for g in gaia], dtype=float),
        ))
        xy = np.array([(s["_x"], s["_y"]) for s in stars], dtype=float)
        radius = float(np.radians(max(_MATCH_ARCSEC, _MATCH_PX * pixel_scale_arcsec) / 3600.0))

        first = _matched_share(wcs, xy, tree, radius)
        if first >= config.ASTROMETRY_GAIA_CHECK_MIN_SHARE:
            return None

        best_share, best_wcs, best_args = first, None, ()
        with tempfile.TemporaryDirectory(prefix="astap-alternative-") as tmp_dir:
            for i, args in enumerate(ALTERNATIVE_ARGS):
                output_base = os.path.join(tmp_dir, f"solve{i}")
                if not await run_alternative(fits_path, output_base, ra_center, dec_center, args):
                    continue
                result = _read_wcs(fits_path, output_base)
                if result is None:
                    continue
                share = _matched_share(result[0], xy, tree, radius)
                if share > best_share:
                    best_share, best_wcs, best_args = share, result[0], args

        if best_wcs is None or best_share < first + config.ASTROMETRY_GAIA_CHECK_MIN_GAIN:
            logger.info(
                "Solve check: %.0f%% of %d bright detections are on a Gaia star, no other "
                "astap solve does better  file=%s",
                first * 100.0, len(stars), fits_filename,
            )
            return None
        logger.warning(
            "Solve check: replacing astap's first solve of %s — %.0f%% of %d bright detections "
            "on a Gaia star, %.0f%% with %s",
            fits_filename, first * 100.0, len(stars), best_share * 100.0, " ".join(best_args),
        )
        return best_wcs
    except Exception as exc:
        logger.warning("Solve check against Gaia failed for %s: %s", fits_filename, exc)
        return None
