"""
Artifacts recognised from the whole frame, before any source is classified.

One source alone cannot be told from a new object here; the frame's other
sources can: a badly cancelled star leaves its residual at the same offset as
every other star of the frame, and a nebula shows many wide uncatalogued
detections at once.
"""

from __future__ import annotations

import math

import numpy as np
from scipy.spatial import cKDTree

import config

# Search radius for the star a residual belongs to, and how far two offsets
# may differ and still be the same one — both in units of the frame's PSF.
_RESIDUAL_SEARCH_PSF = 4.0
_RESIDUAL_TOLERANCE_PSF = 0.5
# An uncatalogued detection this many PSFs wide across its narrow side is
# neither a star nor a trail.
_EXTENDED_PSF = 1.5


def _number(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


# The stored PSF is replaced by the frame's own stars' when they differ by more
# than this factor and at least so many stars say so.
_PSF_MISMATCH = 1.5
_PSF_MIN_STARS = 10


def checked_psf(sources: list[dict], stored_psf: float | None) -> float | None:
    """
    The frame's PSF in arcsec: `stored_psf` (the record's qc_fwhm_median)
    unless the frame's catalogued stars contradict it.

    QC measures before the plate solve, with the scale the headers claim: the
    stored value is in pixels when they give none, and off when they describe
    other optics. The sources' widths use the solved scale.
    """
    widths = []
    for s in sources:
        if s.get("catalog_name") in (None, "MPC") or s.get("_from_subtraction"):
            continue
        if s.get("saturated") or s.get("forced") or s.get("_forced_photometry"):
            continue
        fwhm, elongation = _number(s.get("fwhm")), _number(s.get("elongation"))
        if fwhm and fwhm > 0 and elongation is not None and elongation <= config.STAR_ELONGATION_MAX:
            widths.append(fwhm)
    if len(widths) < _PSF_MIN_STARS:
        return stored_psf
    measured = float(np.median(widths))
    if stored_psf and stored_psf > 0 and 1.0 / _PSF_MISMATCH <= measured / stored_psf <= _PSF_MISMATCH:
        return stored_psf
    return measured


def _plane(sources: list[dict], ra0: float, dec0: float) -> np.ndarray:
    """Positions in arcsec around (ra0, dec0); good to well under a PSF locally."""
    out = np.empty((len(sources), 2))
    scale = math.cos(math.radians(dec0))
    for i, s in enumerate(sources):
        d_ra = (float(s["ra"]) - ra0 + 180.0) % 360.0 - 180.0
        out[i] = d_ra * scale * 3600.0, (float(s["dec"]) - dec0) * 3600.0
    return out


def star_residuals(sources: list[dict], frame_psf_arcsec: float | None) -> set[int]:
    """
    Indices of uncatalogued subtraction candidates that all lie at one common
    offset from catalogued stars: residuals of a PSF that differs from the
    references' (a drift, a tilt), not new objects. How bright they are does
    not matter, so this also catches the ones too faint for
    `_classify._is_residual_of_catalogued_star()` (NGC6888 OIII
    2024-05-29T20-56-06: 180 of 185 candidates 5.9" south, 3-4 mag fainter).
    """
    minimum = config.FRAME_ARTIFACT_MIN_SOURCES
    if minimum <= 0 or not frame_psf_arcsec or frame_psf_arcsec <= 0:
        return set()

    candidates: list[int] = []
    stars: list[int] = []
    for i, s in enumerate(sources):
        if _number(s.get("ra")) is None or _number(s.get("dec")) is None:
            continue
        if s.get("_from_subtraction"):
            if s.get("catalog_name") is None:
                candidates.append(i)
        elif s.get("catalog_name") not in (None, "MPC"):
            stars.append(i)
    if len(candidates) < minimum or not stars:
        return set()

    first = sources[candidates[0]]
    origin = float(first["ra"]), float(first["dec"])
    cand_xy = _plane([sources[i] for i in candidates], *origin)
    star_xy = _plane([sources[i] for i in stars], *origin)

    radius = _RESIDUAL_SEARCH_PSF * frame_psf_arcsec
    owner: list[int] = []
    offsets: list[np.ndarray] = []
    for k, near in enumerate(cKDTree(star_xy).query_ball_point(cand_xy, radius)):
        for j in near:
            owner.append(k)
            offsets.append(cand_xy[k] - star_xy[j])

    found: set[int] = set()
    owners, vectors = np.array(owner, dtype=int), np.array(offsets).reshape(-1, 2)
    while len(set(owners.tolist())) >= minimum:
        groups = cKDTree(vectors).query_ball_point(vectors, _RESIDUAL_TOLERANCE_PSF * frame_psf_arcsec)
        members = max((set(owners[g].tolist()) for g in groups), key=len)
        # In a crowded field some offset repeats by chance.
        chance = len(vectors) * (_RESIDUAL_TOLERANCE_PSF / _RESIDUAL_SEARCH_PSF) ** 2
        if len(members) - chance - 3.0 * math.sqrt(chance) < minimum:
            break
        found |= members
        keep = ~np.isin(owners, list(members))
        owners, vectors = owners[keep], vectors[keep]
    return {candidates[k] for k in found}


def nebula_knots(sources: list[dict], frame_psf_arcsec: float | None) -> set[int]:
    """
    Indices of a nebula's knots and filaments among the ordinary uncatalogued
    detections. Their centroids wander with the seeing, so they read as moved,
    and in a crowd of them some even line up into a track (NGC6992 Ha
    2023-07-26: 65 MOVING_UNKNOWN on one frame).

    Only in a frame with at least FRAME_ARTIFACT_MIN_SOURCES detections wide
    across their narrow side too — a lone one may be a new comet. There every
    uncatalogued detection that is not point-like goes, except a narrow trail.
    A star-like one stays: a nova may well appear in front of a nebula. One
    blended with the nebulosity into a wider detection is lost, even if
    subtraction saw it too (the pair is merged into the ordinary detection).
    """
    minimum = config.FRAME_ARTIFACT_MIN_SOURCES
    if minimum <= 0 or not frame_psf_arcsec or frame_psf_arcsec <= 0:
        return set()

    wide = 0
    knots: set[int] = set()
    for i, s in enumerate(sources):
        if s.get("catalog_name") is not None or s.get("_from_subtraction") or s.get("_streak"):
            continue
        fwhm, elongation = _number(s.get("fwhm")), _number(s.get("elongation"))
        if fwhm is None or elongation is None or elongation < 1.0:
            continue
        # fwhm is the quadrature mean of the two axes.
        narrow_side = fwhm * math.sqrt(2.0 / (1.0 + elongation ** 2)) / frame_psf_arcsec
        if narrow_side > _EXTENDED_PSF:
            wide += 1
            knots.add(i)
        elif elongation <= config.SPACE_DEBRIS_ELONGATION_MIN and (
            fwhm > _EXTENDED_PSF * frame_psf_arcsec or elongation > config.STAR_ELONGATION_MAX
        ):
            knots.add(i)
    return knots if wide >= minimum else set()
