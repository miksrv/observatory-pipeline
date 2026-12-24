"""
tests/test_qc.py — Unit tests for modules/qc.py

All external I/O is mocked:
  - astropy.io.fits.open      → controlled HDU with small numpy image + header dict
  - sep.Background            → returns a mock background object
  - sep.extract               → returns a numpy structured array of fake sources
  - sep.sum_circle            → returns (flux, fluxerr, flags) arrays
  - astroscrappy.detect_cosmics → returns (zero bool mask, clean array)
  - modules.fits_header.extract_headers → returns a minimal header dict
  - shutil.move               → intercepted so no real filesystem moves happen
    (except in tests that explicitly test filesystem behaviour, which create
     real temporary FITS files)

All tests are async because qc.analyze() is declared async.
"""

from __future__ import annotations

import math
import os
import pathlib
import shutil
from contextlib import contextmanager
from typing import Any
from unittest.mock import MagicMock, patch, call

import numpy as np
import pytest
import pytest_asyncio

# ---------------------------------------------------------------------------
# Module under test
# ---------------------------------------------------------------------------
import config
from modules import qc


# ---------------------------------------------------------------------------
# Shared constants
# ---------------------------------------------------------------------------

_IMAGE_SHAPE = (64, 64)
_N_SOURCES = 15       # above QC_STARS_MIN (10)
_A_NORMAL = 1.5       # semi-major axis in pixels → elongation ≈ 1.07, FWHM ≈ 2.4 px
_B_NORMAL = 1.4       # semi-minor axis in pixels
_A_BLUR   = 20.0      # large semi-axes → FWHM ≈ 32 px  × 1.0 arcsec/px = 32 arcsec >> 8
_B_BLUR   = 19.0
_A_TRAIL  = 4.0       # elongation = 4.0 >> QC_ELONGATION_MAX (2.0), FWHM ≈ 6.9 px < 8.0 arcsec threshold
_B_TRAIL  = 1.0

_SKY_BACK   = 800.0
_SKY_RMS    = 20.0
_FITS_PATH  = "/fake/fits/incoming/frame_test.fits"
_OBJECT_NAME = "M51"


# ---------------------------------------------------------------------------
# Helpers — build a numpy structured array matching the sep.extract() layout
# ---------------------------------------------------------------------------

def _make_sources(n: int, a: float, b: float) -> np.ndarray:
    """Return a structured array that mimics sep.extract() output."""
    dtype = np.dtype([
        ("x",    np.float64),
        ("y",    np.float64),
        ("a",    np.float64),
        ("b",    np.float64),
        ("flux", np.float64),
    ])
    sources = np.zeros(n, dtype=dtype)
    # Random, as on the sky: a regular grid repeats one offset, which is what
    # the doubled-star check looks for.
    rng = np.random.default_rng(1)
    sources["x"]    = rng.uniform(5.0, 3000.0, n)
    sources["y"]    = rng.uniform(5.0, 3000.0, n)
    sources["a"]    = a
    sources["b"]    = b
    sources["flux"] = 10000.0
    return sources


def _make_image() -> np.ndarray:
    """Return a small float64 C-contiguous image array."""
    return np.ascontiguousarray(
        np.random.default_rng(42).poisson(800, _IMAGE_SHAPE).astype(np.float64)
    )


# ---------------------------------------------------------------------------
# Mock factories
# ---------------------------------------------------------------------------

class _FakeBackground:
    """
    Minimal stand-in for sep.Background.

    The critical property is that ``ndarray - fake_bkg`` works correctly.
    Python's operator dispatch for ``data - bkg`` calls
    ``type(bkg).__rsub__(bkg, data)`` only when ``data.__sub__`` returns
    NotImplemented.  NumPy's ndarray.__sub__ normally handles unknown types
    by delegating to the right-hand operand's __rsub__, so we must define it
    on the *class*, not the instance.
    """

    def __init__(self, back: float = _SKY_BACK, rms: float = _SKY_RMS) -> None:
        self.globalback: float = back
        self.globalrms:  float = rms
        self._back = back

    def __rsub__(self, other: np.ndarray) -> np.ndarray:
        return np.ascontiguousarray(other - self._back)


def _make_bkg_mock() -> _FakeBackground:
    """Return a background object whose subtraction works with numpy arrays."""
    return _FakeBackground()


class _FakeHDU:
    """Minimal stand-in for an astropy PrimaryHDU."""

    def __init__(self, image: np.ndarray, header: dict[str, Any]) -> None:
        self.data   = image
        self.header = _FakeHeader(header)


class _FakeHeader:
    """Minimal stand-in for astropy.io.fits.Header that supports .get() and []."""

    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)


class _FakeHDUL:
    """Context-manager wrapper around a list of HDUs."""

    def __init__(self, hdus: list[_FakeHDU]) -> None:
        self._hdus = hdus

    def __enter__(self) -> list[_FakeHDU]:
        return self._hdus

    def __exit__(self, *args: Any) -> bool:
        return False


def _make_hdu_mock(image: np.ndarray, header: dict[str, Any]) -> _FakeHDUL:
    """Return a fits.open()-compatible context manager with a single HDU."""
    return _FakeHDUL([_FakeHDU(image, header)])


# ---------------------------------------------------------------------------
# sep.extract side_effect helper — qc.analyze() now calls sep.extract() TWICE:
# once for _build_streak_mask()'s coarse, non-deblended, segmentation_map=True
# pre-pass, and once for the real detection pass. A plain return_value= mock
# would hand the coarse pass the same structured array meant for the real
# detection, which analyze() then tries to unpack as
# `objs, seg = sep.extract(...)` — breaking every test that patches
# sep.extract directly. This discriminates on the segmentation_map kwarg so
# the coarse pass gets an empty "nothing streak-like found" result by
# default, leaving every pre-existing test's behavior unchanged.
# ---------------------------------------------------------------------------

def _empty_coarse_objects() -> np.ndarray:
    return np.zeros(0, dtype=[
        ("a", np.float64), ("b", np.float64),
        ("xmin", np.int32), ("xmax", np.int32),
        ("ymin", np.int32), ("ymax", np.int32),
    ])


def _make_sep_extract_side_effect(sources: np.ndarray):
    def _sep_extract(data, *args, **kwargs):
        if kwargs.get("segmentation_map"):
            return _empty_coarse_objects(), np.zeros(np.asarray(data).shape, dtype=np.int32)
        return sources
    return _sep_extract


def _sum_circle_return(n: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Simulate sep.sum_circle returning healthy flux and flux-error arrays."""
    flux    = np.full(n, 5000.0, dtype=np.float64)
    fluxerr = np.full(n,   50.0, dtype=np.float64)   # SNR = 100 per source
    flags   = np.zeros(n, dtype=np.int32)
    return flux, fluxerr, flags


# ---------------------------------------------------------------------------
# Context manager: patch all external calls at once
# ---------------------------------------------------------------------------

@contextmanager
def _patch_qc(
    sources: np.ndarray,
    header: dict[str, Any] | None = None,
    header_info: dict[str, Any] | None = None,
    cr_raises: bool = False,
    sky_back: float | None = None,
):
    """
    Patch every external dependency of qc.py in one shot.

    Parameters
    ----------
    sources:
        Structured array returned by sep.extract().
    header:
        Raw FITS header dict (returned from fits.open()[0].header).
    header_info:
        Dict returned by fits_header.extract_headers() (provides object_name).
    cr_raises:
        If True, astroscrappy.detect_cosmics raises RuntimeError.
    """
    image = _make_image()

    if header is None:
        # Provide XPIXSZ + FOCALLEN so plate scale resolves to ~1 arcsec/px
        # XPIXSZ=4.83 µm, FOCALLEN=997 mm → 206265 * 0.00483 / 997 ≈ 1.0 arcsec/px
        header = {"XPIXSZ": 4.83, "FOCALLEN": 997.0, "PIXSCALE": None}

    if header_info is None:
        header_info = {
            "object_name": _OBJECT_NAME,
            "instrument":  {"focal_length_mm": 997.0},
        }

    hdul_mock = _make_hdu_mock(image, header)
    bkg_mock  = _FakeBackground(back=sky_back) if sky_back is not None else _make_bkg_mock()
    n = len(sources)

    def _detect_cosmics(data):
        if cr_raises:
            raise RuntimeError("astroscrappy intentional failure")
        crmask = np.zeros(_IMAGE_SHAPE, dtype=bool)
        crmask[0, 0] = True   # exactly 1 CR pixel → cr_fraction = 1/4096
        return crmask, data.astype(np.float32)

    with (
        patch("modules.qc.fits.open", return_value=hdul_mock),
        patch("modules.qc.sep.Background", return_value=bkg_mock),
        patch("modules.qc.sep.extract",    side_effect=_make_sep_extract_side_effect(sources)),
        patch("modules.qc.sep.sum_circle", return_value=_sum_circle_return(n)),
        patch("modules.qc.astroscrappy.detect_cosmics", side_effect=_detect_cosmics),
        patch("modules.qc.extract_headers",             return_value=header_info),
    ):
        yield


# ---------------------------------------------------------------------------
# Test 1 — OK frame
# ---------------------------------------------------------------------------

class TestOkFlag:
    @pytest.mark.asyncio
    async def test_ok_flag(self):
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "OK"
        assert result["rejected_path"] is None

    @pytest.mark.asyncio
    async def test_ok_returns_numeric_metrics(self):
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["fwhm_median"] is not None
        assert result["fwhm_median"] > 0.0
        assert result["elongation_median"] is not None
        assert result["elongation_median"] >= 1.0
        assert result["snr_median"] is not None
        assert result["snr_median"] > 0.0
        assert result["sky_background"] == _SKY_BACK
        assert result["sky_sigma"] == _SKY_RMS
        # star_count is filtered, so it may be <= _N_SOURCES
        # With normal FWHM and elongation, all sources should pass filters
        assert result["star_count"] is not None
        assert result["star_count"] > 0


# ---------------------------------------------------------------------------
# Test 2 — BLUR flag
# ---------------------------------------------------------------------------

class TestBlurFlag:
    @pytest.mark.asyncio
    async def test_blur_flag(self):
        """
        Large semi-axes produce FWHM >> QC_FWHM_MAX_ARCSEC (8.0).
        Plate scale is ~1 arcsec/px (XPIXSZ=4.83 µm, FOCALLEN=997 mm).
        FWHM_px for a=20, b=19 ≈ 2.355 * sqrt((400+361)/2) ≈ 32.5 px
        → ~32.5 arcsec >> 8.0 arcsec threshold.
        """
        sources = _make_sources(_N_SOURCES, _A_BLUR, _B_BLUR)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "BLUR"
        assert result["fwhm_unit"] == "arcsec"
        assert result["fwhm_median"] > 8.0

    @pytest.mark.asyncio
    async def test_blur_no_flag_when_unit_is_pixels(self):
        """
        Without plate scale info, FWHM is in pixels and the BLUR rule is
        suppressed — we cannot compare pixels to the arcsec threshold.
        """
        sources = _make_sources(_N_SOURCES, _A_BLUR, _B_BLUR)
        # Header has no pixel size or focal length — plate scale unknown
        header_no_scale = {"PIXSCALE": None}
        with _patch_qc(sources, header=header_no_scale):
            result = await qc.analyze(_FITS_PATH)

        assert result["fwhm_unit"] == "pixels"
        # Must NOT be BLUR when unit is pixels (could be OK, TRAIL, etc.)
        assert result["quality_flag"] != "BLUR"


# ---------------------------------------------------------------------------
# Test 3 — TRAIL flag
# ---------------------------------------------------------------------------

class TestTrailFlag:
    @pytest.mark.asyncio
    async def test_trail_flag(self):
        """a=4, b=1 → elongation=4.0 > QC_ELONGATION_MAX (2.0); FWHM ≈ 6.9 px stays under 8.0 arcsec."""
        sources = _make_sources(_N_SOURCES, _A_TRAIL, _B_TRAIL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "TRAIL"
        assert result["elongation_median"] > 2.0


def _field(n: int = 150, seed: int = 4) -> np.ndarray:
    """A random star field over a 3000 px frame, fluxes spread like real ones."""
    rng = np.random.default_rng(seed)
    sources = _make_sources(n, _A_NORMAL, _B_NORMAL)
    sources["x"], sources["y"] = rng.uniform(0, 3000, n), rng.uniform(0, 3000, n)
    sources["flux"] = 10 ** rng.uniform(3, 6, n)
    return sources


def _with_ghosts(sources: np.ndarray, share: float, ratio: float, seed: int = 9) -> np.ndarray:
    """The field plus a second image of `share` of its stars, 12 px away."""
    rng = np.random.default_rng(seed)
    ghosts = sources[rng.permutation(len(sources))[: int(share * len(sources))]].copy()
    ghosts["x"] += 6.0 + rng.normal(0, 0.3, len(ghosts))
    ghosts["y"] += 10.4 + rng.normal(0, 0.3, len(ghosts))
    ghosts["flux"] *= ratio
    return np.concatenate([sources, ghosts])


class TestDoubledStars:
    """A mount jump: every star twice, each image round and sharp."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("ratio", [0.95, 0.2])
    async def test_doubled_field_is_trail(self, ratio):
        with _patch_qc(_with_ghosts(_field(), 0.6, ratio)):
            result = await qc.analyze(_FITS_PATH)
        assert result["quality_flag"] == "TRAIL"
        assert result["elongation_median"] < 1.5  # the medians alone see nothing

    @pytest.mark.asyncio
    async def test_can_be_switched_off(self, monkeypatch):
        monkeypatch.setattr(config, "QC_DOUBLED_STARS_MAX_SHARE", 0.0)
        with _patch_qc(_with_ghosts(_field(), 0.6, 0.95)):
            result = await qc.analyze(_FITS_PATH)
        assert result["quality_flag"] == "OK"

    def test_nearly_equal_halves_count_as_one_offset(self):
        # Which half is brighter alternates, so the offsets point both ways.
        doubled = _with_ghosts(_field(), 1.0, 1.0)
        doubled["flux"] *= np.random.default_rng(2).uniform(0.9, 1.1, len(doubled))
        share, length = qc._doubled_share(doubled)
        assert share > 0.4
        assert length == pytest.approx(12.0, abs=1.5)

    @pytest.mark.parametrize("n", [3, 20, 150, 5000])
    def test_a_random_field_is_not_doubled(self, n):
        assert qc._doubled_share(_field(n))[0] < 0.1

    def test_a_globular_cluster_is_not_doubled(self):
        # So crowded that any offset finds a partner for many stars by chance.
        cluster = _field(3000)
        rng = np.random.default_rng(6)
        cluster["x"], cluster["y"] = rng.normal(1500, 120, 3000), rng.normal(1500, 120, 3000)
        assert qc._doubled_share(cluster)[0] < 0.1

    def test_a_few_real_pairs_are_not_a_jump(self):
        assert qc._doubled_share(_with_ghosts(_field(20), 0.2, 0.5)) == (0.0, 0.0)


# ---------------------------------------------------------------------------
# Test 4 — LOW_STARS flag
# ---------------------------------------------------------------------------

class TestLowStarsFlag:
    @pytest.mark.asyncio
    async def test_low_stars_flag(self):
        """5 sources < QC_STARS_MIN (10) → LOW_STARS."""
        sources = _make_sources(5, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "LOW_STARS"
        assert result["star_count"] == 5

    @pytest.mark.asyncio
    async def test_exactly_stars_min_is_not_low(self):
        """Exactly QC_STARS_MIN sources should pass (not LOW_STARS)."""
        import config
        sources = _make_sources(config.QC_STARS_MIN, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] != "LOW_STARS"


# ---------------------------------------------------------------------------
# Test 4b — the degenerate-frame path reports the background too
#
# Audit 2026-08-18, finding M12: with fewer than 3 raw detections the function
# returned LOW_STARS regardless of the background — telling the operator the
# symptom and hiding the cause, which is backwards for the one subsystem whose
# job is to say why a frame was rejected. Cloud, twilight, moonlight or stray
# light drowning the stars is usually exactly the cause.
# ---------------------------------------------------------------------------

class TestDegenerateFrameBackground:
    @pytest.mark.asyncio
    async def test_two_sources_on_a_dark_sky_is_low_stars(self):
        sources = _make_sources(2, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH, move_on_reject=False)

        assert result["quality_flag"] == "LOW_STARS"

    @pytest.mark.asyncio
    async def test_two_sources_under_a_bright_sky_is_bad(self):
        """Two problems at once is BAD by this module's own flag table."""
        import config

        sources = _make_sources(2, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources, sky_back=config.QC_SKY_BACKGROUND_MAX * 2.0):
            result = await qc.analyze(_FITS_PATH, move_on_reject=False)

        assert result["quality_flag"] == "BAD"
        assert result["sky_background"] > config.QC_SKY_BACKGROUND_MAX

    @pytest.mark.asyncio
    async def test_the_background_is_reported_either_way(self):
        sources = _make_sources(2, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH, move_on_reject=False)

        assert result["sky_background"] is not None
        assert result["star_count"] == 2


# ---------------------------------------------------------------------------
# Test 4a — LOW_STARS uses a softer threshold on narrowband filters
# ---------------------------------------------------------------------------

class TestNarrowbandStarsThreshold:
    """
    A narrowband (Hα/[OIII]/[SII]/[NII]) frame of the same field genuinely
    detects far fewer stars than a broadband one — only the sliver of
    stellar continuum that leaks through the line filter is visible — so it
    must be judged against QC_STARS_MIN_NARROWBAND, not QC_STARS_MIN.
    """

    @pytest.mark.asyncio
    async def test_narrowband_below_broadband_min_still_passes(self):
        """
        7 stars is below QC_STARS_MIN (10) but above QC_STARS_MIN_NARROWBAND
        (5) — must NOT be LOW_STARS when the frame's filter is Hα.
        """
        import config
        header_info = {
            "object_name": _OBJECT_NAME,
            "instrument":  {"focal_length_mm": 997.0},
            "observation": {"filter": "Ha"},
        }
        sources = _make_sources(7, _A_NORMAL, _B_NORMAL)
        assert config.QC_STARS_MIN_NARROWBAND < 7 < config.QC_STARS_MIN
        with _patch_qc(sources, header_info=header_info):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] != "LOW_STARS"

    @pytest.mark.asyncio
    async def test_same_star_count_is_low_stars_on_broadband(self):
        """The same 7-star count on a broadband (L) frame IS LOW_STARS."""
        import config
        header_info = {
            "object_name": _OBJECT_NAME,
            "instrument":  {"focal_length_mm": 997.0},
            "observation": {"filter": "L"},
        }
        sources = _make_sources(7, _A_NORMAL, _B_NORMAL)
        assert 7 < config.QC_STARS_MIN
        with _patch_qc(sources, header_info=header_info):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "LOW_STARS"

    @pytest.mark.asyncio
    async def test_narrowband_below_narrowband_min_is_still_low_stars(self):
        """4 stars is below QC_STARS_MIN_NARROWBAND (5) even for Hα -> LOW_STARS."""
        import config
        header_info = {
            "object_name": _OBJECT_NAME,
            "instrument":  {"focal_length_mm": 997.0},
            "observation": {"filter": "H-Alpha"},  # raw spelling, not yet normalized
        }
        sources = _make_sources(4, _A_NORMAL, _B_NORMAL)
        assert 4 < config.QC_STARS_MIN_NARROWBAND
        with _patch_qc(sources, header_info=header_info):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "LOW_STARS"


# ---------------------------------------------------------------------------
# Test 4b — HIGH_BACKGROUND flag
# ---------------------------------------------------------------------------

class TestHighBackgroundFlag:
    @pytest.mark.asyncio
    async def test_high_background_flag(self, monkeypatch):
        """Sky background above QC_SKY_BACKGROUND_MAX -> HIGH_BACKGROUND, even with normal FWHM/elongation/star count."""
        import config
        monkeypatch.setattr(config, "QC_SKY_BACKGROUND_MAX", _SKY_BACK - 1.0)
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "HIGH_BACKGROUND"
        assert result["sky_background"] == _SKY_BACK

    @pytest.mark.asyncio
    async def test_background_under_threshold_stays_ok(self):
        """Default QC_SKY_BACKGROUND_MAX (20000) is comfortably above the fixture's 800 ADU -> OK."""
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "OK"

    @pytest.mark.asyncio
    async def test_high_background_with_low_stars_is_high_background(self, monkeypatch):
        """
        HIGH_BACKGROUND explains a low star count (fainter stars lost in the
        noise) -> HIGH_BACKGROUND, not BAD. Mirrors test_blur_with_low_stars_is_blur.
        """
        import config
        monkeypatch.setattr(config, "QC_SKY_BACKGROUND_MAX", _SKY_BACK - 1.0)
        sources = _make_sources(5, _A_NORMAL, _B_NORMAL)  # below QC_STARS_MIN
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "HIGH_BACKGROUND"

    @pytest.mark.asyncio
    async def test_high_background_and_blur_is_bad(self, monkeypatch):
        """Two independent issues (HIGH_BACKGROUND + BLUR) -> BAD."""
        import config
        monkeypatch.setattr(config, "QC_SKY_BACKGROUND_MAX", _SKY_BACK - 1.0)
        sources = _make_sources(_N_SOURCES, _A_BLUR, _B_BLUR)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "BAD"


# ---------------------------------------------------------------------------
# Test 5 — BAD flag (multiple issues)
# ---------------------------------------------------------------------------

class TestBadFlag:
    @pytest.mark.asyncio
    async def test_bad_flag_blur_and_trail(self):
        """
        a=20, b=1 → FWHM huge (BLUR) AND elongation=20 (TRAIL)
        → two issues → BAD.
        """
        sources = _make_sources(_N_SOURCES, 20.0, 1.0)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "BAD"

    @pytest.mark.asyncio
    async def test_blur_with_low_stars_is_blur(self):
        """
        BLUR + few stars → BLUR (not BAD).
        
        LOW_STARS is only counted when BLUR and TRAIL are both false,
        because a blurred or trailed image naturally explains why
        star_count is low (sources get filtered out). This prevents
        double-counting the same underlying issue.
        """
        sources = _make_sources(5, _A_BLUR, _B_BLUR)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        # BLUR is the root cause; LOW_STARS is a consequence
        assert result["quality_flag"] == "BLUR"


# ---------------------------------------------------------------------------
# Test 6 — Rejected file is actually moved to the correct path
# ---------------------------------------------------------------------------

class TestRejectedFileMoved:
    @pytest.mark.asyncio
    async def test_rejected_file_moved_to_correct_path(self, tmp_path):
        """
        When the frame is rejected, the file must be moved from its source
        path to {FITS_REJECTED}/{object_name}/{FLAG}_{filename}.
        We use tmp_path to avoid touching the real filesystem.
        """
        import config

        # Write a real (tiny) file we can actually move
        src_file = tmp_path / "frame_test.fits"
        src_file.write_bytes(b"SIMPLE  =                    T")  # minimal content

        rejected_root = tmp_path / "rejected"
        rejected_root.mkdir()

        sources = _make_sources(_N_SOURCES, _A_TRAIL, _B_TRAIL)
        header_info = {"object_name": "NGC_1234", "instrument": {"focal_length_mm": None}}

        with (
            patch("modules.qc.fits.open", return_value=_make_hdu_mock(_make_image(), {})),
            patch("modules.qc.sep.Background", return_value=_make_bkg_mock()),
            patch("modules.qc.sep.extract",    side_effect=_make_sep_extract_side_effect(sources)),
            patch("modules.qc.sep.sum_circle",
                  return_value=_sum_circle_return(len(sources))),
            patch("modules.qc.astroscrappy.detect_cosmics",
                  return_value=(np.zeros(_IMAGE_SHAPE, bool), _make_image().astype(np.float32))),
            patch("modules.qc.extract_headers", return_value=header_info),
            patch.object(config, "FITS_REJECTED", str(rejected_root)),
        ):
            result = await qc.analyze(str(src_file))

        assert result["quality_flag"] == "TRAIL"
        rejected_path = result["rejected_path"]
        assert rejected_path is not None
        assert os.path.isfile(rejected_path)
        assert os.path.basename(rejected_path) == f"TRAIL_{src_file.name}"
        assert not src_file.exists(), "Source file should have been moved"

    @pytest.mark.asyncio
    async def test_existing_rejected_file_is_not_overwritten(self, tmp_path):
        """
        Audit 2026-08-18, finding C12: shutil.move() overwrites silently on
        POSIX, so re-rejecting the same original filename destroyed the
        earlier file outright — in the one subsystem whose whole purpose is to
        keep a rejected frame around for manual review.
        """
        import config

        src_file = tmp_path / "frame_test.fits"
        src_file.write_bytes(b"SECOND REJECTION")

        rejected_root = tmp_path / "rejected"
        object_dir = rejected_root / "NGC_1234"
        object_dir.mkdir(parents=True)
        existing = object_dir / "TRAIL_frame_test.fits"
        existing.write_bytes(b"FIRST REJECTION")

        sources = _make_sources(_N_SOURCES, _A_TRAIL, _B_TRAIL)
        header_info = {"object_name": "NGC_1234", "instrument": {"focal_length_mm": None}}

        with (
            patch("modules.qc.fits.open", return_value=_make_hdu_mock(_make_image(), {})),
            patch("modules.qc.sep.Background", return_value=_make_bkg_mock()),
            patch("modules.qc.sep.extract",    side_effect=_make_sep_extract_side_effect(sources)),
            patch("modules.qc.sep.sum_circle",
                  return_value=_sum_circle_return(len(sources))),
            patch("modules.qc.astroscrappy.detect_cosmics",
                  return_value=(np.zeros(_IMAGE_SHAPE, bool), _make_image().astype(np.float32))),
            patch("modules.qc.extract_headers", return_value=header_info),
            patch.object(config, "FITS_REJECTED", str(rejected_root)),
        ):
            result = await qc.analyze(str(src_file))

        assert existing.read_bytes() == b"FIRST REJECTION"
        assert os.path.basename(result["rejected_path"]) == "TRAIL_frame_test_1.fits"
        assert pathlib.Path(result["rejected_path"]).read_bytes() == b"SECOND REJECTION"


class TestUniqueDestination:

    def test_free_path_is_returned_unchanged(self, tmp_path):
        target = str(tmp_path / "BLUR_frame.fits")

        assert qc._unique_destination(target) == target

    def test_suffixes_count_up_past_every_existing_file(self, tmp_path):
        (tmp_path / "BLUR_frame.fits").write_bytes(b"a")
        (tmp_path / "BLUR_frame_1.fits").write_bytes(b"b")
        (tmp_path / "BLUR_frame_2.fits").write_bytes(b"c")

        result = qc._unique_destination(str(tmp_path / "BLUR_frame.fits"))

        assert os.path.basename(result) == "BLUR_frame_3.fits"

    def test_suffix_goes_before_the_extension(self, tmp_path):
        (tmp_path / "BLUR_frame.fits").write_bytes(b"a")

        result = qc._unique_destination(str(tmp_path / "BLUR_frame.fits"))

        assert result.endswith(".fits")


# ---------------------------------------------------------------------------
# Test 7 — Destination directory is created automatically
# ---------------------------------------------------------------------------

class TestDestinationDirectoryCreated:
    @pytest.mark.asyncio
    async def test_destination_directory_created(self, tmp_path):
        """
        The destination directory does not exist before analyze() runs.
        It must be created automatically.
        """
        import config

        src_file = tmp_path / "frame_dir_test.fits"
        src_file.write_bytes(b"SIMPLE  =                    T")

        rejected_root = tmp_path / "rejected_new"
        # Intentionally NOT creating rejected_root — qc.py must create it

        sources = _make_sources(_N_SOURCES, _A_TRAIL, _B_TRAIL)
        header_info = {"object_name": "Andromeda", "instrument": {"focal_length_mm": None}}

        with (
            patch("modules.qc.fits.open",
                  return_value=_make_hdu_mock(_make_image(), {})),
            patch("modules.qc.sep.Background", return_value=_make_bkg_mock()),
            patch("modules.qc.sep.extract",    side_effect=_make_sep_extract_side_effect(sources)),
            patch("modules.qc.sep.sum_circle",
                  return_value=_sum_circle_return(len(sources))),
            patch("modules.qc.astroscrappy.detect_cosmics",
                  return_value=(np.zeros(_IMAGE_SHAPE, bool), _make_image().astype(np.float32))),
            patch("modules.qc.extract_headers", return_value=header_info),
            patch.object(config, "FITS_REJECTED", str(rejected_root)),
        ):
            result = await qc.analyze(str(src_file))

        assert result["rejected_path"] is not None
        expected_dir = rejected_root / "Andromeda"
        assert expected_dir.is_dir(), "Rejected sub-directory was not created"


# ---------------------------------------------------------------------------
# Test 8 — cr_fraction is present and in [0, 1]
# ---------------------------------------------------------------------------

class TestCrFraction:
    @pytest.mark.asyncio
    async def test_cr_fraction_in_result(self):
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert "cr_fraction" in result
        assert result["cr_fraction"] is not None
        assert isinstance(result["cr_fraction"], float)
        assert 0.0 <= result["cr_fraction"] <= 1.0

    @pytest.mark.asyncio
    async def test_cr_fraction_value_matches_mask(self):
        """
        _patch_qc sets exactly 1 True pixel in the mask for a 64×64 image.
        cr_fraction should equal 1/4096.
        """
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        expected = 1.0 / (_IMAGE_SHAPE[0] * _IMAGE_SHAPE[1])
        assert abs(result["cr_fraction"] - expected) < 1e-10


# ---------------------------------------------------------------------------
# Test 9 — astroscrappy failure does not crash the pipeline
# ---------------------------------------------------------------------------

class TestAstroscrappyFailure:
    @pytest.mark.asyncio
    async def test_astroscrappy_failure_does_not_crash(self):
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources, cr_raises=True):
            result = await qc.analyze(_FITS_PATH)

        # Pipeline must not raise; cr_fraction must be None
        assert result["cr_fraction"] is None
        # Other metrics should still be computed
        assert result["quality_flag"] == "OK"
        assert result["fwhm_median"] is not None
        assert result["elongation_median"] is not None


# ---------------------------------------------------------------------------
# Test 10 — Degenerate frame with fewer than 3 detected sources
# ---------------------------------------------------------------------------

class TestDegenerateFrameFewSources:
    @pytest.mark.asyncio
    async def test_fewer_than_3_sources_returns_none_metrics(self):
        """
        When sep.extract returns fewer than 3 sources, FWHM / elongation /
        SNR cannot be reliably estimated.  All metric fields must be None
        and the flag must be LOW_STARS.
        """
        sources = _make_sources(2, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "LOW_STARS"
        assert result["fwhm_median"] is None
        assert result["fwhm_unit"] == "pixels"   # default when metrics absent
        assert result["elongation_median"] is None
        assert result["snr_median"] is None
        assert result["star_count"] == 2

    @pytest.mark.asyncio
    async def test_zero_sources_returns_low_stars(self):
        sources = _make_sources(0, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["quality_flag"] == "LOW_STARS"
        assert result["star_count"] == 0


# ---------------------------------------------------------------------------
# Test 11 — Returned dict always has all required keys
# ---------------------------------------------------------------------------

class TestResultHasAllKeys:
    REQUIRED_KEYS = frozenset({
        "quality_flag",
        "fwhm_median",
        "fwhm_unit",
        "elongation_median",
        "snr_median",
        "sky_background",
        "sky_sigma",
        "star_count",
        "cr_fraction",
        "rejected_path",
        "fwhm_median_px",
    })

    @pytest.mark.asyncio
    async def test_ok_frame_has_all_keys(self):
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert self.REQUIRED_KEYS == set(result.keys())

    @pytest.mark.asyncio
    async def test_rejected_frame_has_all_keys(self):
        sources = _make_sources(_N_SOURCES, _A_TRAIL, _B_TRAIL)
        with (
            _patch_qc(sources),
            patch("modules.qc._move_rejected", return_value="/fake/rejected/path"),
        ):
            result = await qc.analyze(_FITS_PATH)

        assert self.REQUIRED_KEYS == set(result.keys())

    @pytest.mark.asyncio
    async def test_degenerate_frame_has_all_keys(self):
        sources = _make_sources(0, _A_NORMAL, _B_NORMAL)
        with (
            _patch_qc(sources),
            patch("modules.qc._move_rejected", return_value="/fake/rejected/path"),
        ):
            result = await qc.analyze(_FITS_PATH)

        assert self.REQUIRED_KEYS == set(result.keys())

    @pytest.mark.asyncio
    async def test_astroscrappy_failure_has_all_keys(self):
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources, cr_raises=True):
            result = await qc.analyze(_FITS_PATH)

        assert self.REQUIRED_KEYS == set(result.keys())


# ---------------------------------------------------------------------------
# Test 12 — Plate scale logic
# ---------------------------------------------------------------------------

class TestPlateScale:
    @pytest.mark.asyncio
    async def test_fwhm_unit_arcsec_when_scale_known(self):
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH)

        assert result["fwhm_unit"] == "arcsec"

    @pytest.mark.asyncio
    async def test_fwhm_unit_pixels_when_scale_unknown(self):
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        with _patch_qc(sources, header={"PIXSCALE": None}):
            result = await qc.analyze(_FITS_PATH)

        assert result["fwhm_unit"] == "pixels"

    @pytest.mark.asyncio
    async def test_direct_pixscale_keyword_used(self):
        """
        When PIXSCALE is present as a direct arcsec/px value, it should be
        used instead of deriving from XPIXSZ + FOCALLEN.
        """
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)
        # PIXSCALE=1.5 arcsec/px directly; no XPIXSZ/FOCALLEN
        header = {"PIXSCALE": 1.5}
        with _patch_qc(sources, header=header):
            result = await qc.analyze(_FITS_PATH)

        assert result["fwhm_unit"] == "arcsec"
        # FWHM in pixels for a=1.5, b=1.4 ≈ 2.4 px → in arcsec ≈ 3.6
        assert result["fwhm_median"] is not None
        assert result["fwhm_median"] > 0.0


# ---------------------------------------------------------------------------
# Test 13 — Streak masking (satellite trails / diffraction spikes)
#
# Mirrors tests/test_astrometry.py's TestStreakMasking — see that module's
# _build_streak_mask() docstring for the real-data motivation
# (2026-08-07, T_CrB test frame).
# ---------------------------------------------------------------------------

def _make_coarse_object(a: float, xmin: int, xmax: int, ymin: int, ymax: int, b: float = 1.0) -> np.ndarray:
    obj = np.zeros(1, dtype=[
        ("a", np.float64), ("b", np.float64),
        ("xmin", np.int32), ("xmax", np.int32),
        ("ymin", np.int32), ("ymax", np.int32),
    ])
    obj["a"] = a
    obj["b"] = b
    obj["xmin"], obj["xmax"] = xmin, xmax
    obj["ymin"], obj["ymax"] = ymin, ymax
    return obj


class TestStreakMasking:
    @pytest.mark.asyncio
    async def test_long_elongated_streak_is_masked_before_final_extraction(self):
        """
        A coarse candidate that is both highly elongated and far longer than
        any real star's footprint must have its pixels zeroed in the data
        the real (second) sep.extract() call receives. Default _patch_qc()
        header gives ~1.0 arcsec/px, so a 60px-long 1px-wide feature clears
        the default STREAK_MIN_LENGTH_ARCSEC (30").
        """
        calls: list[tuple[np.ndarray, dict]] = []
        streak_col = 5  # within the 64x64 _IMAGE_SHAPE test image

        def _sep_extract(data, *args, **kwargs):
            arr = np.asarray(data)
            calls.append((arr.copy(), kwargs))
            if kwargs.get("segmentation_map"):
                coarse = _make_coarse_object(a=30.0, xmin=streak_col, xmax=streak_col, ymin=0, ymax=60)
                seg = np.zeros(arr.shape, dtype=np.int32)
                seg[0:60, streak_col] = 1
                return coarse, seg
            return _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)

        with _patch_qc(_make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)):
            with patch("modules.qc.sep.extract", side_effect=_sep_extract):
                result = await qc.analyze(_FITS_PATH)

        assert isinstance(result, dict)
        assert len(calls) == 2
        final_data, final_kwargs = calls[1]
        assert not final_kwargs.get("segmentation_map")
        assert np.all(final_data[0:60, streak_col] == 0.0)

    @pytest.mark.asyncio
    async def test_no_plate_scale_still_masks_using_fixed_pixel_floor(self):
        """
        With no plate scale (PIXSCALE=None and no XPIXSZ/FOCALLEN),
        _build_streak_mask() must fall back to its fixed 200px length floor
        rather than skip masking outright.
        """
        calls: list[tuple[np.ndarray, dict]] = []
        streak_col = 5

        def _sep_extract(data, *args, **kwargs):
            arr = np.asarray(data)
            calls.append((arr.copy(), kwargs))
            if kwargs.get("segmentation_map"):
                # bbox diagonal ~250px, well past the 200px fallback floor.
                coarse = _make_coarse_object(a=125.0, xmin=streak_col, xmax=streak_col, ymin=0, ymax=250)
                seg = np.zeros(arr.shape, dtype=np.int32)
                seg[0:60, streak_col] = 1  # only mark within the small test image bounds
                return coarse, seg
            return _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)

        with _patch_qc(_make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL), header={"PIXSCALE": None}):
            with patch("modules.qc.sep.extract", side_effect=_sep_extract):
                await qc.analyze(_FITS_PATH)

        final_data, _ = calls[1]
        assert np.all(final_data[0:60, streak_col] == 0.0)

    @pytest.mark.asyncio
    async def test_default_fixture_leaves_data_untouched(self):
        """Default _patch_qc() fixture (empty coarse pass) must not alter
        data_sub before the real detection call."""
        calls: list[tuple[np.ndarray, dict]] = []
        sources = _make_sources(_N_SOURCES, _A_NORMAL, _B_NORMAL)

        def _sep_extract(data, *args, **kwargs):
            arr = np.asarray(data)
            calls.append((arr.copy(), kwargs))
            if kwargs.get("segmentation_map"):
                return _empty_coarse_objects(), np.zeros(arr.shape, dtype=np.int32)
            return sources

        with _patch_qc(sources):
            with patch("modules.qc.sep.extract", side_effect=_sep_extract):
                await qc.analyze(_FITS_PATH)

        coarse_data, _ = calls[0]
        final_data, _ = calls[1]
        assert np.array_equal(coarse_data, final_data)


# ---------------------------------------------------------------------------
# Star-population medians (audit 2026-08-18, C11)
# ---------------------------------------------------------------------------

_NARROWBAND_HEADER_INFO = {
    "object_name": _OBJECT_NAME,
    "instrument":  {"focal_length_mm": 997.0},
    "observation": {"filter": "Ha"},
}


def _mixed_sources(
    n_stars: int, n_other: int,
    other_a: float, other_b: float,
) -> np.ndarray:
    """Normal stars plus *n_other* sources of a different morphology."""
    stars = _make_sources(n_stars, _A_NORMAL, _B_NORMAL)
    other = _make_sources(n_other, other_a, other_b)
    return np.concatenate([stars, other])


class TestMediansUseTheStarPopulation:
    """
    fwhm_median/elongation_median gate BLUR/TRAIL, so they must describe the
    frame's stars — taken over every raw detection they also carried whatever
    extended, non-stellar morphology the field happened to contain, and a
    well-focused narrowband frame of a nebula could be rejected for what it
    was pointed at.
    """

    @pytest.mark.asyncio
    async def test_elongated_filaments_do_not_force_a_false_trail(self):
        """
        The narrowband nebula case from the finding: the frame is allowed a
        smaller sample (QC_STARS_MIN_NARROWBAND=5), so the clumps can be the
        majority of detections and carry the median outright.
        """
        # 6 round stars + 7 filament-like clumps at elongation 6
        sources = _mixed_sources(6, 7, other_a=6.0, other_b=1.0)

        with _patch_qc(sources, header_info=_NARROWBAND_HEADER_INFO):
            result = await qc.analyze(_FITS_PATH, move_on_reject=False)

        assert result["elongation_median"] < 2.0
        assert result["quality_flag"] == "OK"

    @pytest.mark.asyncio
    async def test_round_extended_clumps_do_not_force_a_false_blur(self):
        # 6 round stars + 7 round-but-extended knots (FWHM ~ 13 px = 13").
        # These pass a roundness cut, so only the relative broad-outlier clip
        # removes them.
        sources = _mixed_sources(6, 7, other_a=6.0, other_b=5.0)

        with _patch_qc(sources, header_info=_NARROWBAND_HEADER_INFO):
            result = await qc.analyze(_FITS_PATH, move_on_reject=False)

        assert result["fwhm_median"] < 8.0
        assert result["quality_flag"] == "OK"

    @pytest.mark.asyncio
    async def test_a_genuinely_blurred_frame_is_still_blur(self):
        """
        The cut that removes extended objects must not cap the very quantity
        BLUR tests: every source here is broad, so nothing is an outlier
        relative to the rest.
        """
        sources = _make_sources(_N_SOURCES, _A_BLUR, _B_BLUR)

        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH, move_on_reject=False)

        assert result["fwhm_median"] > 8.0
        assert result["quality_flag"] in ("BLUR", "BAD")

    @pytest.mark.asyncio
    async def test_a_genuinely_trailed_frame_is_still_trail(self):
        sources = _make_sources(_N_SOURCES, _A_TRAIL, _B_TRAIL)

        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH, move_on_reject=False)

        assert result["elongation_median"] > 2.0
        assert result["quality_flag"] in ("TRAIL", "BAD")

    @pytest.mark.asyncio
    async def test_hot_pixels_do_not_drag_the_fwhm_median_down(self):
        """
        The one absolute cut both subsets keep is STAR_FWHM_MIN_PX. It can
        only bias the estimate upward, so it cannot hide blur.
        """
        # 8 normal stars + 7 detections far sharper than any real star here
        sources = _mixed_sources(8, 7, other_a=0.4, other_b=0.4)

        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH, move_on_reject=False)

        # Median over the 8 stars alone (~3.4"), not dragged toward ~0.9".
        assert result["fwhm_median"] > 3.0

    @pytest.mark.asyncio
    async def test_falls_back_to_all_detections_when_the_subset_empties(self):
        """
        A frame trailed badly enough that its own stars fall outside the
        opposite axis' bound leaves no subset to take a median over — the raw
        median is used, which is what keeps TRAIL reachable there.
        """
        # Elongation 10, FWHM ~ 16.7 px: outside BOTH the roundness cut and
        # the compactness cut, so both subsets are empty.
        sources = _make_sources(_N_SOURCES, 10.0, 1.0)

        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH, move_on_reject=False)

        assert result["elongation_median"] == pytest.approx(10.0)
        assert result["quality_flag"] in ("TRAIL", "BAD")


class TestDegenerateMinorAxisIsClamped:
    """
    `sep` reports a zero (or near-zero) semi-minor axis for a degenerate fit —
    a detection lying along a single pixel row, a cosmic-ray track, a bad
    column. QC substituted an elongation of exactly 1.0 for those, which reads
    as PERFECTLY ROUND: the artifact was admitted into the round population
    fwhm_median is taken over, and TRAIL was structurally unable to fire on
    the very shape it exists to catch. The three other extraction paths clamp
    the minor axis at the narrowest width a pixel grid can express; QC now
    does the same.
    """

    def test_the_clamp_matches_the_other_extraction_paths(self):
        assert qc._MIN_SEMI_MINOR_PX == pytest.approx(1.0 / math.sqrt(12.0))

    @pytest.mark.asyncio
    async def test_a_zero_minor_axis_reads_as_elongated_not_round(self):
        """A line-like artifact must not be reported as a round star."""
        sources = _make_sources(_N_SOURCES, a=5.0, b=0.0)

        with _patch_qc(sources):
            result = await qc.analyze(_FITS_PATH, move_on_reject=False)

        # a / (1/sqrt(12)) — how elongated the feature would be if it were
        # exactly one pixel wide, which is the most it can honestly claim.
        assert result["elongation_median"] == pytest.approx(5.0 / qc._MIN_SEMI_MINOR_PX)
        assert result["elongation_median"] > config.QC_ELONGATION_MAX
        assert result["quality_flag"] in ("TRAIL", "BAD")


# ---------------------------------------------------------------------------
# Hot-pixel floor in pixels (STAR_FWHM_MIN_PX)
# ---------------------------------------------------------------------------

class TestHotPixelFloorIsInPixels:
    """
    STAR_FWHM_MIN_ARCSEC=2.5 removed nearly every real star at 0.38"/px
    (ZWO ASI585MC, NGC 7331). A hot pixel's footprint is set by the pixel
    grid, so the floor is STAR_FWHM_MIN_PX and must cut the same sources
    at any plate scale.
    """

    # a = b = 0.8 → FWHM ≈ 1.88 px: a compact but real PSF.
    # a = b = 0.4 → FWHM ≈ 0.94 px: sharper than a lit 2×2 block.
    _STAR_AB = 0.8
    _HOT_AB = 0.4

    @pytest.mark.asyncio
    @pytest.mark.parametrize("header", [
        {"XPIXSZ": 2.9, "FOCALLEN": 1568.0, "PIXSCALE": None},   # 0.38"/px
        {"XPIXSZ": 4.83, "FOCALLEN": 997.0, "PIXSCALE": None},   # 1.0"/px
        {"XPIXSZ": 5.8, "FOCALLEN": 400.0, "PIXSCALE": None},    # 3.0"/px
        {"PIXSCALE": None},                                        # no scale at all
    ])
    async def test_same_cut_at_every_plate_scale(self, header):
        assert qc._compute_fwhm_pixels(self._STAR_AB, self._STAR_AB) >= config.STAR_FWHM_MIN_PX
        assert qc._compute_fwhm_pixels(self._HOT_AB, self._HOT_AB) < config.STAR_FWHM_MIN_PX
        n_stars, n_hot = 12, 9
        sources = _mixed_sources(0, n_hot, self._HOT_AB, self._HOT_AB)
        sources = np.concatenate([_make_sources(n_stars, self._STAR_AB, self._STAR_AB), sources])

        with _patch_qc(sources, header=header):
            result = await qc.analyze(_FITS_PATH, move_on_reject=False)

        assert result["star_count"] == n_stars
        assert result["fwhm_median_px"] == pytest.approx(
            qc._compute_fwhm_pixels(self._STAR_AB, self._STAR_AB))
