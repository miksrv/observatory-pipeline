"""
config.py — Load all pipeline configuration from environment variables.

Every module imports from here. No module should contain hardcoded paths,
thresholds, or credentials.
"""

import os
from dotenv import load_dotenv

load_dotenv()


def _require(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise ValueError(f"Required environment variable '{name}' is not set. "
                         f"Check your .env file.")
    return value


def _get(name: str, default: str) -> str:
    return os.getenv(name, default)


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------
API_BASE_URL: str = _require("API_BASE_URL")
API_KEY: str = _require("API_KEY")

# ---------------------------------------------------------------------------
# FITS directory paths
# ---------------------------------------------------------------------------
FITS_INCOMING: str = _get("FITS_INCOMING", "/fits/incoming")
FITS_ARCHIVE: str = _get("FITS_ARCHIVE", "/fits/archive")
FITS_REJECTED: str = _get("FITS_REJECTED", "/fits/rejected")
# Untouched colour originals of one-shot-colour (Bayer) frames, kept for the
# operator's own stacking — pipeline.py analyses a mono copy instead (see
# modules/cfa.py) and never writes here after the initial copy.
FITS_RAW_ARCHIVE: str = _get("FITS_RAW_ARCHIVE", "/fits/raw")

# ---------------------------------------------------------------------------
# ASTAP plate solver
# ---------------------------------------------------------------------------
ASTAP_BINARY: str = _get("ASTAP_BINARY", "/usr/local/bin/astap")
ASTAP_CATALOGS: str = _get("ASTAP_CATALOGS", "/astap/catalogs")
# Optional FOV hint in degrees (0 = auto-detect from FITS headers)
ASTAP_FOV_HINT: float = float(_get("ASTAP_FOV_HINT", "0"))
# Ask astap for SIP distortion coefficients (`-sip y`) on top of the linear
# TAN solution. A wide field is not a plane: on a 2° frame (M51, ASI6200 at
# 1000 mm) the linear solve put stars 14-28" off Gaia in the outer third of
# the field — no catalog match, so every one became UNKNOWN/MOVING_UNKNOWN —
# while the SIP solve kept them within 1.4". Harmless on a narrow field,
# where the coefficients come out near zero.
ASTAP_SIP_ENABLED: bool = _get("ASTAP_SIP_ENABLED", "true").strip().lower() in ("true", "1", "yes")
# When the first attempt finds no match, try the same narrow search once more
# at full resolution with more stars (`-z 1 -s 1000`) before the wide retry
# below. astap's automatic downsampling (×2 or ×3) merges the stars of a
# crowded field: in December 2026 this solved 23 of the 53 frames astap had
# given up on (globular cluster M3, narrowband NGC281, faint ASI585MC frames),
# about 2-4 s each. Runs only on a frame the first attempt failed.
ASTAP_RETRY_FULL_RESOLUTION: bool = _get("ASTAP_RETRY_FULL_RESOLUTION", "true").strip().lower() in ("true", "1", "yes")
# When the first attempt (narrow, header-based search window) completes
# cleanly but finds no match, retry once with a wide/effectively-blind search
# radius before giving up. Worth having on by default: the header's own
# RA/Dec estimate (e.g. mount pointing) can be off by several degrees while
# the frame itself is perfectly solvable — see the 2026-08-12 IC3322A
# incident (mount pointing off by ~10° in Dec).
ASTAP_RETRY_WIDE_SEARCH: bool = _get("ASTAP_RETRY_WIDE_SEARCH", "true").strip().lower() in ("true", "1", "yes")
# Search radius (degrees) for that retry. 30° comfortably covers the ~10°
# mount-pointing offset seen in the incident above with margin to spare,
# without paying the cost of a full all-sky blind search on every genuine
# non-solve (clouds, trailing, too few stars).
ASTAP_WIDE_SEARCH_RADIUS_DEG: float = float(_get("ASTAP_WIDE_SEARCH_RADIUS_DEG", "30"))
# Subprocess timeout (seconds) for the ordinary narrow, header-based search
# attempt. 60s comfortably covers a normal ~2-5s solve with margin for a
# loaded host; raise it only if narrow solves themselves are routinely
# timing out on your hardware (rare — that usually points at a missing/
# corrupt catalog file or an overloaded host instead).
ASTAP_TIMEOUT_SEC: float = float(_get("ASTAP_TIMEOUT_SEC", "60"))
# Subprocess timeout (seconds) for the wide/effectively-blind retry attempt
# (config.ASTAP_WIDE_SEARCH_RADIUS_DEG). Deliberately a SEPARATE, larger
# budget from ASTAP_TIMEOUT_SEC — a blind search over tens of degrees against
# the full star catalog is a fundamentally more expensive match than a
# narrow, header-guided one, and sharing the narrow attempt's 60s budget was
# real incident, 2026-08-13: re-running ANALYZE on the 24 mis-pointed
# IC3322A frames (see ASTAP_RETRY_WIDE_SEARCH above) fixed only 1 of them —
# manually reproducing the exact same astap invocation showed the wide
# attempt still hadn't produced any output after several minutes, so almost
# every retry was being killed by the shared 60s timeout before it could
# finish; _run_astap_attempt() deliberately does NOT retry a timeout any
# further ("a wider radius wouldn't fix that"), so a too-short budget here
# silently reproduces the exact same stale header-WCS fallback on every
# re-analysis. No universal default fits every host/catalog-size
# combination — time a manual `astap -f <file> -d <catalogs> -speed 0 -wcs
# -r <ASTAP_WIDE_SEARCH_RADIUS_DEG>` run on your own hardware and set this a
# comfortable margin above it.
ASTAP_WIDE_SEARCH_TIMEOUT_SEC: float = float(_get("ASTAP_WIDE_SEARCH_TIMEOUT_SEC", "240"))

# ---------------------------------------------------------------------------
# Quality control thresholds
# ---------------------------------------------------------------------------
QC_FWHM_MAX_ARCSEC: float = float(_get("QC_FWHM_MAX_ARCSEC", "8.0"))
QC_ELONGATION_MAX: float = float(_get("QC_ELONGATION_MAX", "2.0"))
# A mount jump during the exposure leaves every star twice, each half round and
# sharp. More than this share of the brightest stars with a companion at one
# common offset flags the frame TRAIL. Doubled frames measure 0.1-0.6, normal
# ones up to 0.06, dense fields included. 0 disables.
QC_DOUBLED_STARS_MAX_SHARE: float = float(_get("QC_DOUBLED_STARS_MAX_SHARE", "0.1"))
QC_SNR_MIN: float = float(_get("QC_SNR_MIN", "5.0"))
QC_STARS_MIN: int = int(_get("QC_STARS_MIN", "10"))
# Maximum acceptable median sky background (ADU). Frames exceeding this are
# rejected as HIGH_BACKGROUND — twilight, moonlight, cloud, or stray light
# raise the background without necessarily blurring FWHM or trailing stars,
# so BLUR/TRAIL/LOW_STARS alone can miss it. Default is
# a generic, generous ballpark relative to SATURATION_ADU — tune to your own
# site's typical dark-sky background (log the actual qc_sky_background
# values your setup reports on good frames, then set this a comfortable
# margin above them).
QC_SKY_BACKGROUND_MAX: float = float(_get("QC_SKY_BACKGROUND_MAX", "50000.0"))
# Star-count floor applied instead of QC_STARS_MIN when the frame's own
# filter is narrowband (see NARROWBAND_FILTERS below). A narrowband frame of
# the exact same field genuinely detects far fewer stars than a broadband one
# — only the sliver of stellar continuum that leaks through an Hα/[OIII]/
# [SII]/[NII] bandpass is visible at all — so holding it to the broadband
# QC_STARS_MIN systematically rejects perfectly good narrowband data as
# LOW_STARS. Still must clear the hard-coded floor of 3 raw detections
# enforced independently in modules/qc.py before either threshold applies.
QC_STARS_MIN_NARROWBAND: int = int(_get("QC_STARS_MIN_NARROWBAND", "5"))

# ---------------------------------------------------------------------------
# Narrowband filters
# ---------------------------------------------------------------------------
# Emission-line filters whose bandpass is too narrow to carry a
# representative sample of field stars, or a trustworthy Gaia DR3 photometric
# zero-point — see CLAUDE.md's "Filters — real astronomy context" section.
# Compared against the *normalized* filter short code (see
# modules/normalizer.normalize_filter_name()/is_narrowband()), so this must
# use those canonical codes ("Ha", "OIII", "SII", "NII"), not raw header
# spellings like "H-Alpha" or "[OIII]".
# Multi-band filters for one-shot-colour cameras (L-eNhance, L-eXtreme,
# L-uLtimate, NBZ, and the dual/tri/quad-band families) belong here too: each
# passes two or three emission lines and blocks everything between them, so
# where stars are concerned it is as narrow as a single-line filter. They were
# missing, so such a frame was held to the broadband QC_STARS_MIN and had a
# Gaia zero-point computed for it that no bandpass supports (audit 2026-08-18,
# finding M9).
NARROWBAND_FILTERS: frozenset[str] = frozenset(
    f.strip() for f in _get(
        "NARROWBAND_FILTERS",
        "Ha,OIII,SII,NII,LeNhance,LeXtreme,LuLtimate,NBZ,QuadBand,TriBand,DuoBand",
    ).split(",") if f.strip()
)

# ---------------------------------------------------------------------------
# Star detection filtering (astrometry module)
# These parameters filter raw SEP detections to keep only point sources (stars)
# and reject extended objects (nebula parts, galaxies) and artifacts.
# ---------------------------------------------------------------------------
# Hot/warm-pixel floor, in PIXELS: a hot pixel's footprint is fixed by the
# pixel grid, whatever the optics. With the pipeline's moment-based FWHM
# (2.3548 * sqrt((a² + b²) / 2)) a single lit pixel measures 0.68 px and a
# fully lit 2×2 block 1.18 px; no PSF, however well sampled, is that sharp.
# It used to be STAR_FWHM_MIN_ARCSEC=2.5, which on a 0.38"/px camera
# (ZWO ASI585MC at 1568 mm, 2026-09-23) sat above nearly every real star.
# The per-frame PSF bound in astrometry/_extraction.py (psf / 1.5) still
# does the finer work of rejecting clusters that clear this floor.
STAR_FWHM_MIN_PX: float = float(_get("STAR_FWHM_MIN_PX", "1.2"))
STAR_FWHM_MAX_ARCSEC: float = float(_get("STAR_FWHM_MAX_ARCSEC", "8.0"))
STAR_ELONGATION_MAX: float = float(_get("STAR_ELONGATION_MAX", "1.5"))
# Upper elongation bound for the LOOSE `sources_all` list that
# modules/astrometry/_extraction.py feeds to catalog matching and anomaly
# detection — deliberately far above STAR_ELONGATION_MAX, since a trailed
# detection is exactly what modules/anomaly_detector/ needs to see in order
# to classify SPACE_DEBRIS at all.
#
# It must stay comfortably ABOVE SPACE_DEBRIS_EDGE_ELONGATION_MIN (see that
# setting below). As a hardcoded 5.0 it sat below the 6.0 edge threshold, so
# a trailed source near the frame edge was cut at extraction time and the
# edge branch of the SPACE_DEBRIS classification could never fire on
# anything — the exact case that threshold was raised to handle (audit
# 2026-08-18, finding C2). modules/astrometry/_extraction.py logs a warning
# when a deployment configures the two into that dead state again.
#
# The default leaves room for a genuinely short trail: the streak pre-pass
# (STREAK_* below) already masks out anything both highly elongated AND
# longer than STREAK_MIN_LENGTH_ARCSEC, so what reaches this bound is a
# sub-30" trail — a fast NEO or a short debris streak — whose a/b ratio
# scales with how narrow this frame's PSF is. The bound still rejects the
# degenerate ratios a near-zero minor axis produces (_extraction.py clamps
# `b` to 1e-6 rather than dividing by zero).
SOURCES_ALL_ELONGATION_MAX: float = float(_get("SOURCES_ALL_ELONGATION_MAX", "15.0"))
STAR_SNR_MIN: float = float(_get("STAR_SNR_MIN", "50.0"))

# SEP source extraction parameters
SEP_DETECT_THRESH: float = float(_get("SEP_DETECT_THRESH", "10.0"))  # sigma above background
SEP_MIN_AREA: int = int(_get("SEP_MIN_AREA", "15"))  # minimum connected pixels

# ---------------------------------------------------------------------------
# Streak masking (astrometry + qc + subtraction modules)
# ---------------------------------------------------------------------------
# A satellite/aircraft trail crossing a single exposure, or a diffraction-spike
# arm radiating from a bright/saturated star, is frequently too faint along
# parts of its length to survive as one connected sep.extract() object even
# with deblending disabled — real incident, 2026-08-07, `T_CrB` test frame
# (`T_CrB_Light_L_60_2024-05-28T19-06-10.fits`): a full-frame satellite trail
# fragmented into several small, roundish sep objects at the ordinary
# detection settings, each individually clearing STAR_ELONGATION_MAX and
# getting reported as an ordinary star (on the difference image in
# modules/subtraction.py, the same trail fragmented into 40+ separate
# elongated candidates, each independently classifiable as its own
# SPACE_DEBRIS anomaly). A coarse, low-threshold, non-deblended pre-pass finds
# these long thin features BEFORE the real point-source extraction runs and
# masks their pixels out, so they can never fragment into false stars/
# candidates in the first place. This intentionally leaves the real
# extraction's own deblend_cont completely untouched — it is exactly as
# effective at splitting a genuinely close double star in a crowded field as
# before this fix.
#
# Only a coarse candidate that is BOTH highly elongated (>=
# STREAK_ELONGATION_MIN) AND far longer than any real stellar PSF footprint
# (bounding-box diagonal >= STREAK_MIN_LENGTH_ARCSEC) gets masked — an
# ordinary star, even a blended pair, never reaches that combination.
#
# Deliberately lower than SEP_DETECT_THRESH/SUBTRACTION_DETECT_SIGMA (both
# 10.0/5.0 by default) — verified against real data (2026-08-07, T_CrB test
# frames): at 5.0σ, a genuinely faint satellite trail's brightness dips below
# the coarse pass's own threshold often enough that it still fragments into
# dozens of small, disconnected coarse candidates too short to individually
# clear STREAK_MIN_LENGTH_ARCSEC — on the subtraction diff image specifically,
# 21 of 42 original false SPACE_DEBRIS-eligible candidates survived at 5.0σ;
# dropping to 3.0σ let the coarse pass connect nearly the entire trail into
# one long feature, leaving just 1.
STREAK_DETECT_SIGMA: float = float(_get("STREAK_DETECT_SIGMA", "3.0"))
STREAK_ELONGATION_MIN: float = float(_get("STREAK_ELONGATION_MIN", "5.0"))
STREAK_MIN_LENGTH_ARCSEC: float = float(_get("STREAK_MIN_LENGTH_ARCSEC", "30.0"))
# Small dilation applied to the coarse streak mask before it's subtracted out,
# so the (unresolved, often noisy) segmentation boundary doesn't leave a thin
# rim of trail pixels just outside the mask still detectable as their own
# tiny fragment.
STREAK_MASK_DILATE_ARCSEC: float = float(_get("STREAK_MASK_DILATE_ARCSEC", "3.0"))

# ---------------------------------------------------------------------------
# Saturation detection (astrometry + subtraction modules)
# ---------------------------------------------------------------------------
# Sensor pixel value (ADU) at/above which a pixel is considered saturated.
# Default assumes a 16-bit sensor with some headroom below the hard 65535
# ceiling for non-linearity near full well — tune per camera. Each file is
# also capped at the largest value its integer BITPIX can store (255 for an
# 8-bit export) — modules/fits_header.saturation_adu().
SATURATION_ADU: float = float(_get("SATURATION_ADU", "60000"))
# Radius (arcsec) around a saturated pixel that modules/subtraction.py
# excludes from difference-image source detection, to suppress astroalign
# residual artifacts around bright/saturated stars (see docs/ISSUES.md #1, #2).
SATURATION_MASK_RADIUS_ARCSEC: float = float(_get("SATURATION_MASK_RADIUS_ARCSEC", "10.0"))
# An uncatalogued detection within this many FWHM of a saturated source in the
# same frame — FWHM of the saturated source itself, which grows with its
# brightness — is part of that source's halo, diffraction spikes or
# subtraction residual, not an object of its own (modules/anomaly_detector/).
# A fixed SATURATION_MASK_RADIUS_ARCSEC is too small for a really bright
# star: on the 2026-10-28 M45 run 43 MOVING_UNKNOWN alerts were halo
# fragments 23-48" from the Pleiades (Alcyone's FWHM measured 48"), and
# three more lay 20" from Vesta at V=6. Saturated trails (a streak's FWHM is
# its length) and galaxies are never halo sources. Trade-off: a transient that close to
# a saturated star is lost — its magnitude would be unmeasurable anyway.
# 0 disables the check.
SATURATED_HALO_RADIUS_FWHM: float = float(_get("SATURATED_HALO_RADIUS_FWHM", "2.0"))

# ---------------------------------------------------------------------------
# Plate-solve plausibility
#
# A solved WCS is treated as authoritative by construction: every source
# position, every catalog match and every anomaly's coordinates come from it,
# and no downstream module has anything to compare it against. Nothing checked
# it beyond "astap said Solution found" and "the axes are celestial" — and a
# blind wide-radius retry (ASTAP_RETRY_WIDE_SEARCH) is statistically the most
# likely place for a false star-pattern match to be accepted (audit
# 2026-08-18, finding H15).
#
# These bracket the plate scale a real optical setup can produce. A solution
# whose scale falls outside them is not a marginal one, it is a wrong one:
# below the floor no amateur telescope resolves, above the ceiling the frame
# would not be an image of a star field at all. Widen them for an unusual
# instrument rather than switching the check off.
ASTROMETRY_PIXEL_SCALE_MIN_ARCSEC: float = float(_get("ASTROMETRY_PIXEL_SCALE_MIN_ARCSEC", "0.05"))
ASTROMETRY_PIXEL_SCALE_MAX_ARCSEC: float = float(_get("ASTROMETRY_PIXEL_SCALE_MAX_ARCSEC", "60.0"))
# Largest SIP distortion a solve may claim anywhere on the frame, as a fraction
# of the frame diagonal. A solve above it is repeated with other astap options
# and rejected if none helps. Real telescope fields stay around 1% (2° wide)
# or below; astap's bad fits were 4.9-6.7%. Raise it for a very wide lens.
ASTROMETRY_SIP_MAX_DISPLACEMENT_FRAC: float = float(_get("ASTROMETRY_SIP_MAX_DISPLACEMENT_FRAC", "0.03"))
# Check every solve against Gaia: when fewer than this share of the frame's
# bright detections land on a Gaia star, astap solves the frame again with other
# options (~2 s each) and the solve that fits Gaia best is used, if it gains at
# least MIN_GAIN. See modules/astrometry/_gaia_check.py. MIN_SHARE 0 = off.
ASTROMETRY_GAIA_CHECK_MIN_SHARE: float = float(_get("ASTROMETRY_GAIA_CHECK_MIN_SHARE", "0.97"))
ASTROMETRY_GAIA_CHECK_MIN_GAIN: float = float(_get("ASTROMETRY_GAIA_CHECK_MIN_GAIN", "0.02"))

# ---------------------------------------------------------------------------
# Recovering a lost science payload
#
# The frame record itself survives an API outage: POST /frames has already
# succeeded by then and the file is archived. What is lost when the 3-attempt
# retry on POST /sources or POST /anomalies is exhausted is that run's entire
# source or anomaly list — no re-post, no "needs re-analysis" flag, and no way
# to tell afterwards that anything is missing (audit 2026-08-18, finding H19).
#
# pipeline.py answers that by queueing the work back onto the task queue the
# worker already drains. This bounds how many times a single frame may be
# re-queued that way: a transient outage clears within one, while a permanent
# failure (a 4xx the retry decorator deliberately doesn't retry) would
# otherwise re-queue itself forever. 0 disables recovery entirely.
API_RECOVERY_MAX_ATTEMPTS: int = int(_get("API_RECOVERY_MAX_ATTEMPTS", "2"))

# What the worker does when the API stops answering (connection refused,
# timeouts, 5xx after the three quick retries) while a cheap probe request
# fails too: it holds the request it has in hand — the frame's finished
# analysis, an item's progress report — and tries again every this many
# seconds until the API answers, instead of moving on to the next frame. On
# 2026-11-05 a three-minute outage otherwise reported unregistered frames as
# done. A request that fails while the probe answers is that request's own
# error and fails as before. 0 = the old behaviour (fail after the quick
# retries). The watcher never waits.
API_OUTAGE_RETRY_SEC: float = float(_get("API_OUTAGE_RETRY_SEC", "300"))

# Read timeout (s) for POST /frames/{id}/sources. Saving several hundred
# sources takes the API well over the 30 s every other call gets; a client
# timeout there retried the POST while the first one was still running on
# the server, and the two collided on its unique keys (HTTP 500, M51 run).
API_SOURCES_TIMEOUT_SEC: float = float(_get("API_SOURCES_TIMEOUT_SEC", "180"))

# Positions per POST /sources/near/batch request. A frame's history query is
# split into chunks of neighbouring declinations, so each request's bounding
# box — and the API's memory for it — covers a strip of the field, not all
# of it (a ~700-source frame over a 300-frame field exhausted the hosting's
# 256 MB PHP limit).
HISTORY_BATCH_MAX_POSITIONS: int = int(_get("HISTORY_BATCH_MAX_POSITIONS", "100"))

# ---------------------------------------------------------------------------
# Cross-matching
# ---------------------------------------------------------------------------
MATCH_CONE_ARCSEC: float = float(_get("MATCH_CONE_ARCSEC", "5.0"))
# Default widened from 30" to 120": fast-moving objects like Vesta travel ~60"/hr,
# so 30" was too tight to detect cross-frame position shifts reliably.
MOVING_CONE_ARCSEC: float = float(_get("MOVING_CONE_ARCSEC", "120.0"))

# --- Fast movers: the time-scaled extension of MOVING_CONE_ARCSEC ----------
# MOVING_CONE_ARCSEC alone is a FIXED radius around the source's current
# position, so an object that moved further than it between two frames has
# its own previous position outside the search entirely — "shifted" can never
# be confirmed and the object falls through to a generic UNKNOWN (no track
# chart, no ephemeris) or is dropped as FIRST_OBSERVATION (audit 2026-08-18,
# finding H3). How far an object can legitimately have moved is not a
# constant at all: it is a rate times the gap between the two frames.
#
# The plausible upper rate for something this pipeline should still be
# calling a "moving object" — a fast NEO trailing within a single exposure
# runs 20–30"/min (see CLAUDE.md's exposure-midpoint discussion). Anything
# faster is a satellite, which the SPACE_DEBRIS branch catches on elongation
# alone without needing a previous position at all.
MOVING_RATE_ARCSEC_PER_MIN: float = float(_get("MOVING_RATE_ARCSEC_PER_MIN", "30.0"))
# Hard ceiling on the extended radius, whatever the elapsed time works out
# to. The cone's false-positive risk grows with its area — every extra
# historical detection swept in is another candidate for the "its old
# position has vacated" test — and this also bounds how wide
# _prefetch.py has to make its batch query.
MOVING_CONE_MAX_ARCSEC: float = float(_get("MOVING_CONE_MAX_ARCSEC", "600.0"))
# Only frames this recent extend the cone at all. Past this gap, rate × time
# exceeds the ceiling for any rate worth considering, so the extension would
# degenerate into "the whole ceiling, always" — i.e. a permanently wide cone
# in which some unrelated historical detection is nearly always present, the
# exact false-positive mode the two-condition "shifted" test exists to stop.
# A gap this long is also a different observing session, where the pairing of
# "something left A" with "something appeared at B" carries little weight.
MOVING_EXTEND_MAX_GAP_MIN: float = float(_get("MOVING_EXTEND_MAX_GAP_MIN", "30.0"))

# --- Confirming an alert with the frames around it -------------------------
# An alert is checked against the other frames of the same field taken within
# this many minutes of it, before and after (modules/anomaly_detector/
# _confirm.py). A MOVING_UNKNOWN must line up with detections in them on a
# straight track and must not move with the telescope (a hot pixel follows
# the dither); it is dropped only when a frame that should show the track
# shows nothing there. An UNKNOWN must be detected again in a later frame of
# its position through the same filter.
# With no such frame — a sequence's last frame, or detection run as soon as a
# frame arrives — the alert stands as before. 0 disables the check.
ALERT_CONFIRM_WINDOW_MIN: float = float(_get("ALERT_CONFIRM_WINDOW_MIN", "180.0"))
# A frame showing at least SUSPECT_FRAME_MIN_SOURCES uncatalogued, star-like
# (round, PSF-sized, unsaturated, not from subtraction) sources brighter than
# SUSPECT_FRAME_MAG is not to be trusted on its own: Gaia is complete far
# below that, so they are ghost copies of real stars — a mount jump or
# double exposure (M63 L 2021-03-16) or a drifting, half-failed frame (M82 G
# 2020-08-21, 23 of them). On the 2026-10-22 run three frames had 4-23 such
# sources and the other 519 at most one. In such a frame an alert stands
# only when the frames around it confirm it (ALERT_CONFIRM_WINDOW_MIN).
# SUSPECT_FRAME_MIN_SOURCES = 0 disables the check.
SUSPECT_FRAME_MAG: float = float(_get("SUSPECT_FRAME_MAG", "15.0"))
SUSPECT_FRAME_MIN_SOURCES: int = int(_get("SUSPECT_FRAME_MIN_SOURCES", "3"))
# A subtraction candidate wider than this many times the frame's PSF stands
# as an alert only when the frames around it confirm it: on the 2026-10-22
# run 60 alerts were such blobs (3-20 × PSF) over pure noise in the frame
# itself — uncancelled background in the difference image. A new comet is
# diffuse too, but still there in the next frames. 0 disables.
SUBTRACTION_DIFFUSE_FWHM_RATIO: float = float(_get("SUBTRACTION_DIFFUSE_FWHM_RATIO", "2.5"))
# At least this many sources of a frame must show the same artifact before the
# detector drops them: uncatalogued subtraction candidates at one common offset
# from catalogued stars (residuals of a mismatched PSF), or wide uncatalogued
# detections (a nebula). Fewer are classified one by one. 0 disables both.
FRAME_ARTIFACT_MIN_SOURCES: int = int(_get("FRAME_ARTIFACT_MIN_SOURCES", "5"))

DELTA_MAG_ALERT: float = float(_get("DELTA_MAG_ALERT", "0.5"))

# --- Statistical variability detection (modules/anomaly_detector/) ---------
# The Δmag branches of the classifier used to fire ONLY for a source whose
# Simbad OTYPE already said "variable"/"binary"/"galaxy" — but Simbad is the
# only catalog that writes a real OTYPE at all (_gaia.py/_2mass.py/
# _panstarrs.py all hardcode the generic "STAR"), so a star known only
# through Gaia DR3 — the overwhelming majority of any field — could change
# brightness by several magnitudes and be silently dropped. The variability
# detector could therefore only ever confirm variability the catalog already
# knew about, never discover any (audit 2026-08-18, finding C1).
#
# These two settings drive the catalog-independent fallback: a source whose
# OWN same-filter history is long enough and tight enough to establish a
# quiescent baseline, and whose current magnitude departs from that baseline
# by more than VARIABILITY_SIGMA times its own historical scatter, is
# reported as a VARIABLE_STAR candidate regardless of what (if anything) the
# catalogs call it.
#
# Minimum number of same-filter historical detections required before that
# scatter is considered meaningful at all. Below this the source simply falls
# through to "no anomaly", exactly as before — three epochs is the smallest
# sample from which a median plus a deviation from it carries any weight.
VARIABILITY_MIN_EPOCHS: int = int(_get("VARIABILITY_MIN_EPOCHS", "3"))
# How many times its own historical scatter the current magnitude must depart
# from the historical median. This is what keeps an intrinsically noisy source
# (poor SNR, blended neighbour, variable seeing) from alerting every night:
# such a source has a large scatter, so a large Δmag is unremarkable for it.
# DELTA_MAG_ALERT still applies on top as an absolute floor, so a source with
# an implausibly tight history can't alert on a photometrically meaningless
# change.
VARIABILITY_SIGMA: float = float(_get("VARIABILITY_SIGMA", "3.0"))
# How many consecutive same-filter epochs — this one included — must show the
# change before any Δmag classification (VARIABLE_STAR, BINARY_STAR, the
# brightening SUPERNOVA_CANDIDATE) fires. A single deviant epoch is what a
# cosmic ray or hot pixel in the aperture produces, and on the NGC 7331 run
# 115 of the 136 VARIABLE_STARs were exactly that: one faint star, one frame,
# brighter, and back to normal on the next (2026-09-23). A real change that
# persists fires one epoch later. 1 disables the confirmation.
VARIABILITY_CONFIRM_EPOCHS: int = int(_get("VARIABILITY_CONFIRM_EPOCHS", "2"))
# The light-curve VARIABLE_STAR (no catalog says the source varies) is judged
# only on a measurement worth judging: a magnitude error at most
# VARIABILITY_MAX_MAG_ERR, and a FWHM at most VARIABILITY_MAX_FWHM_RATIO times
# the frame's own PSF. A source at the detection limit — forced photometry
# keeps only the epochs that noise pushed above its SNR threshold — reads
# about 1 mag "brighter" with mag_err 0.2-0.3; an extended knot's aperture
# magnitude follows the seeing. Together they were 220 of the 287
# VARIABLE_STARs on the 2026-10-22 M51/M63/M82 run. Catalogued variables
# (Simbad V*, RR, ...) are not gated.
VARIABILITY_MAX_MAG_ERR: float = float(_get("VARIABILITY_MAX_MAG_ERR", "0.1"))
VARIABILITY_MAX_FWHM_RATIO: float = float(_get("VARIABILITY_MAX_FWHM_RATIO", "2.0"))

# Faintest predicted visual magnitude (V) for an MPC/SkyBot object to be
# eligible for source matching. Objects fainter than this are almost certainly
# below the pipeline's detection threshold and would only ever "match" to an
# unrelated background star (real incident, 2026-08-10: SkyBot returned 130+
# asteroids in a 1° Vesta field, most at V > 20; the pipeline matched each one
# to its nearest unmatched star, producing dozens of spurious ASTEROID
# anomalies that didn't move between frames). Set to your telescope's
# approximate detection limit for the typical exposure time.
MPC_MAG_LIMIT: float = float(_get("MPC_MAG_LIMIT", "19.0"))

# IMCCE's SkyBot intermittently answers a valid cone search with a body that is
# not a VOTable ("No table found"); the same query moments later succeeds. Every
# frame hit by such a blip used to lose all MPC matching (lookatstars,
# 2026-10-12). A failed query is retried up to SKYBOT_MAX_ATTEMPTS times in
# total, waiting SKYBOT_RETRY_DELAY_SEC before the second attempt and doubling
# the wait after each further failure. 1 disables retrying.
SKYBOT_MAX_ATTEMPTS: int = int(_get("SKYBOT_MAX_ATTEMPTS", "3"))
SKYBOT_RETRY_DELAY_SEC: float = float(_get("SKYBOT_RETRY_DELAY_SEC", "3.0"))

# Where known asteroids and comets in a field come from, in order of
# preference: "skybot" (IMCCE) and "jpl" (JPL Small-Body Identification API,
# modules/catalog_matcher/_sbident.py). The first source that answers decides
# the frame; the next is asked only when one fails. SkyBot answered 502 for
# days from 2026-10-23, and every frame ingested meanwhile lost its
# ASTEROID/COMET matching. JPL needs the observer's site (SITE_LAT/SITE_LON/
# SITE_ELEV below) — it accepts no geocentric observer.
MPC_SOURCES: tuple[str, ...] = tuple(
    name.strip().lower() for name in _get("MPC_SOURCES", "skybot,jpl").split(",") if name.strip()
)
# A source that failed is asked last for this long, so a frame does not spend
# a down service's whole retry budget before reaching the one that works.
# 0 always keeps the MPC_SOURCES order.
MPC_SOURCE_COOLDOWN_SEC: float = float(_get("MPC_SOURCE_COOLDOWN_SEC", "900"))
# One JPL sb_ident request (it integrates every candidate orbit — ~25 s for a
# 1-2 deg field).
JPL_SBIDENT_TIMEOUT_SEC: float = float(_get("JPL_SBIDENT_TIMEOUT_SEC", "120"))
# Total attempts for one JPL request, on a transport error or a 5xx; the wait
# before each retry is SKYBOT_RETRY_DELAY_SEC, doubled after each.
JPL_SBIDENT_MAX_ATTEMPTS: int = int(_get("JPL_SBIDENT_MAX_ATTEMPTS", "2"))

# Where the stellar catalogs come from, each a list in order of preference.
# The first source that answers decides the frame (an empty field included —
# every source of one catalog serves the same data and the same identifiers,
# so history does not split by source); the next is asked only when one
# fails. CDS Strasbourg, home of Simbad and VizieR, was unreachable for days
# from 2026-10-28, and every frame ingested meanwhile lost its Simbad object
# types and its 2MASS/Pan-STARRS matches.
#
# SIMBAD_SERVERS: host names astroquery knows — the CDS original and its
# official mirror at Harvard (modules/catalog_matcher/_simbad.py).
SIMBAD_SERVERS: tuple[str, ...] = tuple(
    name.strip().lower()
    for name in _get("SIMBAD_SERVERS", "simbad.cds.unistra.fr,simbad.harvard.edu").split(",")
    if name.strip()
)
# TWOMASS_SOURCES / PANSTARRS_SOURCES: a VizieR host name (the CDS original,
# or a mirror — vizier.idia.ac.za carries 2MASS but not Pan-STARRS), or
# "gaia" for the ESA Gaia archive's copy of the catalog
# (modules/catalog_matcher/_gaia_archive.py: gaiadr1.tmass_original_valid,
# gaiadr2.panstarrs1_original_valid). The archive copy of Pan-STARRS answers
# a sparse field in under a minute and gives up on a dense one (M33,
# NGC 6946) — a best effort, not a full replacement of VizieR.
TWOMASS_SOURCES: tuple[str, ...] = tuple(
    name.strip().lower()
    for name in _get("TWOMASS_SOURCES", "vizier.cds.unistra.fr,vizier.idia.ac.za,gaia").split(",")
    if name.strip()
)
PANSTARRS_SOURCES: tuple[str, ...] = tuple(
    name.strip().lower()
    for name in _get("PANSTARRS_SOURCES", "vizier.cds.unistra.fr,gaia").split(",")
    if name.strip()
)
# GAIA_SOURCES: "esa" (the ESA Gaia archive) and "ari"
# (the full gaiadr3.gaia_source at ARI Heidelberg's TAP service,
# gaia.ari.uni-heidelberg.de) — the same catalog with the same source_id. ESA
# was offline for the DR4 release from 2026-11-25 to 2026-12-02. Empty = no
# Gaia DR3 matching.
GAIA_SOURCES: tuple[str, ...] = tuple(
    name.strip().lower()
    for name in _get("GAIA_SOURCES", "esa,ari").split(",")
    if name.strip()
)
# Most Gaia DR3 stars kept per cone, brightest first (`ORDER BY
# phot_g_mean_mag`). A dense Milky Way cone (M27: ~700 000 stars) is cut here;
# the answer is then complete down to the faintest G it holds, the same over the
# whole field, and a warning says how deep. The old astroquery query cut at
# 50 000 stars by distance and left frame corners with no Gaia. ~200 000 stars
# take ~2.5 min and ~20 MB per tile (cached once); detections reach G ~19-20.
# Part of the Gaia cache key: changing it re-queries every tile.
GAIA_MAX_STARS: int = int(_get("GAIA_MAX_STARS", "200000"))
# A stellar-catalog source that failed is asked last for this long (the MPC
# sources have MPC_SOURCE_COOLDOWN_SEC). 0 always keeps the configured order.
CATALOG_SOURCE_COOLDOWN_SEC: float = float(_get("CATALOG_SOURCE_COOLDOWN_SEC", "900"))
# Client-side timeout of one Simbad request (connect and read, seconds).
# astroquery's own `timeout` is the server's execution limit and applies to
# asynchronous jobs only; without this a Simbad host that accepts the
# connection and never answers holds the frame forever and the next server
# is never asked. VizieR queries have astroquery's 60 s.
SIMBAD_TIMEOUT_SEC: float = float(_get("SIMBAD_TIMEOUT_SEC", "120"))
# The connect phase of that timeout (TCP and TLS handshake), seconds, capped
# at SIMBAD_TIMEOUT_SEC. A host that does not even complete a handshake is
# down, and one query sends several requests (pyvo first fetches the TAP
# capabilities, trying two URLs): with the full SIMBAD_TIMEOUT_SEC on each, a
# Harvard mirror stuck in the TLS handshake cost every frame 4 minutes in
# November 2026 before the next server was asked. 0 = no separate connect
# limit (the whole SIMBAD_TIMEOUT_SEC).
SIMBAD_CONNECT_TIMEOUT_SEC: float = float(_get("SIMBAD_CONNECT_TIMEOUT_SEC", "15"))
# Socket timeout (seconds, per connect and per read) of every request to the
# ESA Gaia archive and to ARI Heidelberg (GAIA_SOURCES): the Gaia DR3 cone and the archive copies of 2MASS and
# Pan-STARRS (TWOMASS_SOURCES / PANSTARRS_SOURCES entry "gaia"). astroquery's
# Gaia client set none, and on 2026-11-04 a Pan-STARRS cone held the worker
# on an open, silent socket for 30 h. A synchronous archive job answers only
# when it has finished, and on 2026-11-04 a 100-row cone took ~2 min (one
# over 3) — so this is generous: it only has to end a stall, not a slow answer.
# Per connect / per read, not a total; 0 = no timeout.
GAIA_ARCHIVE_TIMEOUT_SEC: float = float(_get("GAIA_ARCHIVE_TIMEOUT_SEC", "300"))

# ---------------------------------------------------------------------------
# Edge-of-frame geometry (astrometry + subtraction + anomaly_detector modules)
# ---------------------------------------------------------------------------
# Fraction of the frame's width/height (NAXIS1/NAXIS2) treated as "near the
# edge". Coma and other off-axis optical aberrations progressively stretch a
# star's PSF toward the corners/edges of a wide-field frame — a perfectly
# ordinary, non-moving star there can measure an inflated `elongation` for
# purely optical reasons, not because it's a trail. modules/astrometry/_extraction.py
# (and modules/subtraction.py, for diff-image candidates) flags any source
# whose pixel position falls within this fraction of NAXIS1/NAXIS2 from any
# edge as `near_edge` — see SPACE_DEBRIS_EDGE_ELONGATION_MIN below for how
# modules/anomaly_detector/ uses it. No universal default fits every
# telescope/corrector combination — a well-corrected wide-field refractor
# needs a much smaller margin than a fast Newtonian; tune to how far coma
# actually reaches into your own frames.
EDGE_MARGIN_FRAC: float = float(_get("EDGE_MARGIN_FRAC", "0.05"))
# Elongation threshold for the "single-exposure trail" SPACE_DEBRIS shortcut
# in modules/anomaly_detector/ (an unmatched source with no history at its
# current position needs no further evidence beyond this to be classified
# SPACE_DEBRIS — see that module's docstring). Extracted to config instead of
# staying hardcoded so the edge-aware variant below has a documented
# counterpart to sit next to.
SPACE_DEBRIS_ELONGATION_MIN: float = float(_get("SPACE_DEBRIS_ELONGATION_MIN", "3.0"))
# Same shortcut, but for a source flagged `near_edge` — a substantially
# higher bar, since coma alone can already push an ordinary star's elongation
# past SPACE_DEBRIS_ELONGATION_MIN near the edge of a wide-field frame. Real
# incident, 2026-08-07: 4 T_CrB frames produced 305 anomalies, the vast
# majority being coma-elongated but otherwise ordinary corner stars firing
# this exact shortcut. A genuine single-exposure satellite/debris trail is
# typically far more elongated than coma alone produces, so raising the bar
# near the edge (rather than removing the elongation-alone shortcut there
# entirely) keeps real edge-of-frame trails detectable while filtering out
# the aberration.
SPACE_DEBRIS_EDGE_ELONGATION_MIN: float = float(_get("SPACE_DEBRIS_EDGE_ELONGATION_MIN", "6.0"))

# ---------------------------------------------------------------------------
# Image subtraction
# ---------------------------------------------------------------------------
# Minimum number of archived reference frames required to attempt subtraction.
SUBTRACTION_MIN_FRAMES: int = int(_get("SUBTRACTION_MIN_FRAMES", "3"))
# Detection threshold on the difference image (multiples of background RMS).
SUBTRACTION_DETECT_SIGMA: float = float(_get("SUBTRACTION_DETECT_SIGMA", "5.0"))
# A reference frame captured with a different camera/rotator orientation than
# the new frame (e.g. a meridian flip) is coarse-pre-rotated by the known
# WCS-derived angle before being handed to astroalign — see
# modules/subtraction.py's _prerotate_reference() and CLAUDE.md's "camera
# rotation" discussion. Below this many degrees of difference, the rotation
# is skipped entirely: astroalign's own sub-pixel registration already
# absorbs a small residual angle, and rotating (interpolating) the reference
# array for a fraction of a degree only adds blur for no real benefit.
SUBTRACTION_PREROTATE_MIN_DEG: float = float(_get("SUBTRACTION_PREROTATE_MIN_DEG", "2.0"))
# Resample a reference onto the new frame through both frames' plate solves
# when both carry SIP distortion terms, instead of astroalign's single affine
# transform. A wide field's distortion is not affine: references from another
# night (slightly different pointing) left star residuals across the outer
# third of 2° M51 frames. Frames without SIP keep astroalign.
SUBTRACTION_ALIGN_BY_WCS: bool = _get("SUBTRACTION_ALIGN_BY_WCS", "true").strip().lower() in ("true", "1", "yes")
# Worst reference seeing worth stacking, as a multiple of the NEW frame's own
# measured FWHM. Differencing a sharp frame against a blurred reference leaves
# the classic ring-shaped residual at every star in the field — a mismatched
# PSF, not a transient — and also raises the noise floor that the real faint
# transients have to clear. Since QC-failed frames are archived rather than
# dropped, the per-object directory the reference stack is drawn from now
# mixes BLUR/TRAIL frames in with good ones (audit 2026-08-18, finding H10).
#
# The comparison uses the QCFWHM header pipeline.py stamps at archive time; a
# frame carrying no such key (archived before that existed, or placed there by
# hand) is kept, since it cannot be judged either way. Screening never costs
# the frame its subtraction: if it would leave fewer than
# SUBTRACTION_MIN_FRAMES, the unscreened set is used instead.
SUBTRACTION_REF_MAX_FWHM_RATIO: float = float(_get("SUBTRACTION_REF_MAX_FWHM_RATIO", "1.5"))
# Largest fractional plate-scale difference between the new frame's solve and
# a reference's archived one. TELESCOP cannot separate optics (INDI writes the
# mount's name there), so two telescopes on one mount with the same camera are
# told apart by scale; so are binning modes and a reducer. One instrument's own
# solves agree to well under 1%. No fallback — another optics' frame makes a
# wrong difference image, not a degraded one.
SUBTRACTION_REF_MAX_SCALE_DIFF: float = float(_get("SUBTRACTION_REF_MAX_SCALE_DIFF", "0.05"))

# --- Edge-zone diff candidates ---------------------------------------------
# Every candidate in the EDGE_MARGIN_FRAC zone used to be dropped outright, on
# the strength of a real incident (2026-08-10: 53 of 80 UNKNOWN alerts were
# from_subtraction + near_edge, every one a coma residual of an ordinary
# catalogued star). But that also means a genuine transient landing near the
# edge — which a dithered sequence makes routine — can never be found by
# subtraction at all (audit 2026-08-18, finding H11).
#
# These two settings replace the blanket rejection with the property that
# actually separates the two. Coma and the other off-axis aberrations stretch
# a PSF into an arc, and it is the *mismatch* between two such arcs that the
# median stack fails to cancel, so a coma residual is elongated and usually
# weak. A round, strong residual at the edge is not that shape at all.
#
# Both bars are deliberately stricter than their whole-frame equivalents:
# STAR_ELONGATION_MAX allows 1.5 anywhere in the frame, and detection itself
# only asks for SUBTRACTION_DETECT_SIGMA. In the edge zone, where the false
# positives concentrate, a candidate has to be clearly better than merely
# acceptable to be worth reporting.
SUBTRACTION_EDGE_ELONGATION_MAX: float = float(_get("SUBTRACTION_EDGE_ELONGATION_MAX", "1.3"))
SUBTRACTION_EDGE_SNR_MIN: float = float(_get("SUBTRACTION_EDGE_SNR_MIN", "10.0"))

# A subtraction candidate is starlight only if its brightest pixel shares its
# light with the adjacent ones. Below this fraction of what the frame's own
# PSF puts there, it is a cluster of hot pixels, which is as wide as a star
# and passes the FWHM floor (SH2-109 Ha 2021-08-20: 441 candidates on one
# frame; 99% of them below 0.5, 1% of the stars). 0 disables.
SUBTRACTION_HOT_PIXEL_MIN_SPREAD: float = float(_get("SUBTRACTION_HOT_PIXEL_MIN_SPREAD", "0.5"))

# --- Subtraction residuals of catalogued stars -----------------------------
# An uncatalogued subtraction candidate lying within this many of its own
# FWHM of a catalogued star of about the same measured brightness is that
# star's own residual — a coma-shifted or imperfectly cancelled PSF whose
# centroid landed just outside MATCH_CONE_ARCSEC — not a transient. Its
# aperture photometry, taken on the new frame at that position, is dominated
# by the star itself, which is why the magnitudes agree. The 2026-09-22
# IC3322A test run had 10 such UNKNOWN alerts, all 5-7" (1.5-2 FWHM) from a
# same-magnitude star, recurring at the same positions across sessions.
# Expressed in FWHM rather than arcseconds because the pipeline serves
# several telescopes and cameras: how far a PSF's residual can land from the
# star scales with the PSF, not with a fixed angle. The radius never drops
# below MATCH_CONE_ARCSEC (inside it the source would have been matched), and
# a candidate with no FWHM uses twice that cone. Trade-off: a genuine
# transient much fainter than a neighbour this close is suppressed too (its
# measured magnitude is the star's). 0 disables the check.
SUBTRACTION_RESIDUAL_RADIUS_FWHM: float = float(_get("SUBTRACTION_RESIDUAL_RADIUS_FWHM", "2.5"))
SUBTRACTION_RESIDUAL_MAX_DMAG: float = float(_get("SUBTRACTION_RESIDUAL_MAX_DMAG", "1.0"))
# How much FAINTER than the star a residual may measure. A residual is part
# of the star's light, so it is never much brighter than the star but often
# fainter: on the 2026-10-22 M51 run (1.53″/px, 2° field) 65 UNKNOWN /
# MOVING_UNKNOWN alerts were candidates 5-7″ from a star and 1.0-1.9 mag
# fainter than it. SUBTRACTION_RESIDUAL_MAX_DMAG stays the bound on the
# brighter side, so a transient outshining its neighbour is never suppressed.
SUBTRACTION_RESIDUAL_MAX_FAINTER_DMAG: float = float(_get("SUBTRACTION_RESIDUAL_MAX_FAINTER_DMAG", "2.0"))

# --- Correlated noise in the difference image ------------------------------
# A candidate's significance was computed as flux / (rms * sqrt(npix)), which
# assumes each pixel's noise is independent of its neighbours'. It is not: a
# reference frame goes through one or two interpolation passes (the optional
# pre-rotation, then astroalign's own resampling), and interpolation spreads
# each input pixel's noise across several output pixels. The aperture then
# holds fewer independent measurements than it holds pixels, so the real
# significance is lower than the formula says — systematically, and worst
# after a large pre-rotation (audit 2026-08-18, finding H13).
#
# The factor is measured from the frame's own difference image rather than
# assumed, by comparing its per-pixel scatter against the scatter of a
# box-averaged copy: for independent noise the second falls as 1/box, and
# whatever it falls short of that is the correlation. This caps how large a
# correction that measurement is allowed to produce; 1.0 disables it and
# restores the previous formula exactly.
SUBTRACTION_NOISE_CORR_MAX: float = float(_get("SUBTRACTION_NOISE_CORR_MAX", "4.0"))

# ---------------------------------------------------------------------------
# Photometry — sensor gain
# ---------------------------------------------------------------------------
# Sensor gain in electrons per ADU, used for the Poisson term of the aperture
# flux error in modules/photometry.py and modules/forced_photometry.py. The
# raw aperture sum is in ADU, but photon shot noise is Poissonian in
# ELECTRONS: with N_e = flux_adu * gain electrons, the variance back in ADU is
# N_e / gain**2 = flux_adu / gain. Treating flux_adu itself as the variance —
# which the formula did before — is only correct at exactly 1 e-/ADU, and real
# cameras almost never are (CCD ~0.5-2; CMOS anywhere from well under 1 to
# several). Above 1 the error came out overstated, so the SNR was understated
# and forced photometry systematically failed real faint objects against
# FORCED_PHOTOMETRY_MIN_SNR; below 1 the reverse, and noise was reported as a
# significant detection (audit 2026-08-18, finding C7).
#
# Blank (the default) means "read it from each frame's own header". The
# EGAIN keyword is preferred over GAIN there, and this is the one place in
# the pipeline where that order matters: on most CMOS cameras EGAIN is the
# true e-/ADU conversion while GAIN is the camera's own gain SETTING in
# arbitrary vendor units (0-500 on a ZWO ASI, say). Feeding such a setting
# into the formula above would be far more wrong than assuming 1.0, so a
# header value outside the plausible e-/ADU range is rejected with a warning
# and 1.0 is used instead — see modules/photometry.py's _resolve_gain().
#
# Set this explicitly when your capture software writes no usable EGAIN and
# you know your sensor's real conversion factor.
_photometry_gain_raw: str = _get("PHOTOMETRY_GAIN_E_PER_ADU", "").strip()
PHOTOMETRY_GAIN_E_PER_ADU: float | None = (
    float(_photometry_gain_raw) if _photometry_gain_raw else None
)

# --- Colour term in the Gaia zero-point ------------------------------------
# A star's instrumental magnitude in R (or B, V, I, ...) differs from its
# Gaia broadband G magnitude by an amount that depends on the star's own
# colour, not by a constant. Fitting a single median offset — all this
# pipeline did before — therefore leaves a systematic bias in every
# mag_calibrated, and that bias drifts night to night with whatever mix of
# red and blue reference stars the field happened to provide. It can shift
# many stars in one epoch together by more than DELTA_MAG_ALERT, i.e. produce
# a frame-wide false variability signal (audit 2026-08-18, finding H5).
#
# modules/photometry.py calibrates with
#   catalog_mag - mag_instrumental = zero_point + k * (BP-RP - reference colour)
# where k is a FIXED per-filter value from PHOTOMETRY_COLOR_TERMS below and
# only the zero point is fitted per frame. k is a property of the telescope +
# camera + filter, not of the night: fitting it frame by frame (the first
# version of this) made the decision to apply it at all flip between
# neighbouring frames whenever the field's colour span sat near
# PHOTOMETRY_COLOR_TERM_MIN_SPAN, and every star then "changed" by
# k * (its colour - reference) between epochs — 146 false VARIABLE_STARs on
# the 2026-09-22 IC3322A test run, 32 of them on the one B frame whose fit
# happened to pass.
#
# The per-frame fit still runs, but only to LOG the k this frame measured next
# to the configured one — that log is how PHOTOMETRY_COLOR_TERMS is calibrated
# for a new instrument. A filter with no configured k gets no colour term,
# i.e. the plain median offset used before H5.
PHOTOMETRY_COLOR_TERM_ENABLED: bool = _get("PHOTOMETRY_COLOR_TERM_ENABLED", "true").lower() in ("true", "1", "yes")


def _parse_color_terms(raw: str) -> dict[str, float]:
    """'B:-1.0,G:-0.45' -> {'B': -1.0, 'G': -0.45}; malformed entries are skipped."""
    terms: dict[str, float] = {}
    for item in raw.split(","):
        name, sep, value = item.partition(":")
        if not sep or not name.strip():
            continue
        try:
            terms[name.strip()] = float(value)
        except ValueError:
            continue
    return terms


# Fixed colour term k (mag/mag against Gaia BP-RP) per NORMALIZED filter name
# (the same tokens modules/normalizer.py produces — L, R, G, B, V, ...), as
# "FILTER:k" pairs. Empty by default: the right values depend on the optics
# and camera. Measure them from the "colour term measured" log lines over a
# few nights and take each filter's median.
PHOTOMETRY_COLOR_TERMS: dict[str, float] = _parse_color_terms(_get("PHOTOMETRY_COLOR_TERMS", ""))
# The three below gate the per-frame DIAGNOSTIC fit only (see above).
# Minimum number of reference stars carrying a usable BP-RP colour before a
# slope is fitted at all. A slope from a handful of stars is noise.
PHOTOMETRY_COLOR_TERM_MIN_REFS: int = int(_get("PHOTOMETRY_COLOR_TERM_MIN_REFS", "10"))
# Minimum spread in BP-RP (mag) across those references. A slope fitted over a
# field whose stars all share one colour is unconstrained — extrapolating it to
# a source of a different colour is worse than not correcting at all.
PHOTOMETRY_COLOR_TERM_MIN_SPAN: float = float(_get("PHOTOMETRY_COLOR_TERM_MIN_SPAN", "0.5"))
# Largest |k| considered physically plausible for a broadband filter against
# Gaia G. A fit beyond this is a degenerate one (outliers, a bad reference
# set), and is discarded in favour of the plain constant offset.
PHOTOMETRY_COLOR_TERM_MAX: float = float(_get("PHOTOMETRY_COLOR_TERM_MAX", "1.5"))

# --- Screening the zero-point reference stars ------------------------------
# Gaia publishes its own opinion of each source's reliability, and a star it
# calls variable, flags as a duplicated_source, or gives a high RUWE
# (astrometric goodness of fit — an unresolved binary or a blend) is exactly
# what must not anchor a photometric calibration (audit 2026-08-18, finding
# H6). 1.4 is the community-standard RUWE cut for "well-behaved single star".
#
# Screening only ever narrows the reference set; if it would leave fewer than
# the 3 references a zero point needs, modules/photometry.py logs that and
# calibrates off the unscreened set instead — a slightly worse zero point
# beats none at all.
PHOTOMETRY_REF_MAX_RUWE: float = float(_get("PHOTOMETRY_REF_MAX_RUWE", "1.4"))

# --- Largest acceptable zero-point uncertainty ------------------------------
# A frame whose zero point is known worse than this (standard error of the
# median, 1.2533 × reference scatter / √n, in mag) is left uncalibrated rather
# than calibrated badly: every star inherits the zero point's error together,
# and on the NGC 7331 run one frame calibrated off 4 stars with scatter 0.28
# (standard error 0.18) put all of them 0.4 mag too bright — 25 VARIABLE_STAR
# alerts from one epoch (2026-09-23). An uncalibrated frame costs only its own
# Δmag comparisons. Deliberately not a cap on the scatter itself, which a
# well-populated field of mixed colours legitimately has. In magnitudes, so
# instrument-independent; <= 0 disables the check.
PHOTOMETRY_MAX_ZERO_POINT_ERR: float = float(_get("PHOTOMETRY_MAX_ZERO_POINT_ERR", "0.1"))

# --- Sky annulus statistics ------------------------------------------------
# Sigma-clipping threshold for the per-source sky annulus. Without it the
# annulus median takes in whatever else happens to fall in the ring — a
# neighbouring star, a cosmic ray, or (worst) the host galaxy's own light
# under a SUPERNOVA_CANDIDATE — and that contamination is subtracted straight
# out of the source's flux. The bias is systematic and worst exactly where
# photometry matters most: dense fields and the neighbourhoods of galaxies
# (audit 2026-08-18, finding H7). 3 sigma is the conventional cut.
PHOTOMETRY_SKY_SIGMA_CLIP: float = float(_get("PHOTOMETRY_SKY_SIGMA_CLIP", "3.0"))

# --- Minimum significance for a calibrated magnitude -----------------------
# Aperture photometry ran for any source whose net flux came out positive,
# however marginally, and the resulting magnitude then travelled onward with
# nothing to say how little it meant. A source at the detection limit produces
# a number that can wander past DELTA_MAG_ALERT on noise alone (audit
# 2026-08-18, finding M6).
#
# Below this significance the aperture measurement is still reported —
# flux_aperture, flux_err, snr and mag_instrumental are real measurements and
# an operator may want them — but mag_calibrated stays None and `calibrated`
# stays False, so `mag` is None and no Δmag branch can fire on it. 3 sigma
# matches FORCED_PHOTOMETRY_MIN_SNR, which draws the same line for the same
# reason on the other detection path.
PHOTOMETRY_MIN_SNR: float = float(_get("PHOTOMETRY_MIN_SNR", "3.0"))

# --- Blending in forced photometry -----------------------------------------
# Forced photometry measures a fixed aperture at a catalog position without
# ever asking what else is in it. Two stars closer than a couple of FWHM share
# most of their light, so each measurement is really the pair's combined flux,
# reported as one star's magnitude with nothing on the wire to say otherwise
# (audit 2026-08-18, finding M8).
#
# This is the separation, in units of the frame's own measured FWHM, within
# which a neighbouring catalog entry makes a forced measurement untrustworthy.
# Such a position is skipped rather than reported: the wire schema has no
# field for "blended", and a contaminated magnitude presented as a clean one
# is worse than a missing recovery — the same reasoning that drops a
# below-threshold measurement instead of reporting it as an upper limit.
# 0 disables the check.
FORCED_PHOTOMETRY_BLEND_FWHM: float = float(_get("FORCED_PHOTOMETRY_BLEND_FWHM", "2.0"))

# ---------------------------------------------------------------------------
# Forced photometry (modules/forced_photometry.py) — reverse matching
# ---------------------------------------------------------------------------
# A second, independent pass run AFTER catalog_matcher.py's forward matching:
# for every Gaia DR3 star (and every MPC/SkyBot object) within this frame's
# footprint that has no corresponding entry in sources_all, measure the flux
# at that exact predicted pixel position anyway, instead of silently treating
# it as "not detected". Recovers objects too faint for the blind SEP
# extraction's necessarily-high detection threshold (SEP_DETECT_THRESH),
# and — just as importantly — catalog stars the blind extractor's own star
# filter (elongation/FWHM/SNR bounds) or WCS residual happened to miss even
# though they are bright enough to detect. See modules/forced_photometry.py's
# own docstring for the full rationale ("forced photometry" / "precovery").
#
# Set false to disable this pass entirely (it adds one aperture-photometry
# measurement per eligible catalog star/MPC object, on top of the already-
# fetched Gaia/MPC field lists — no new network queries).
FORCED_PHOTOMETRY_ENABLED: bool = _get("FORCED_PHOTOMETRY_ENABLED", "true").lower() in ("true", "1", "yes")
# Faintest Gaia DR3 G-band magnitude eligible for forced photometry. Same
# rationale as MPC_MAG_LIMIT above: forcing a measurement on literally every
# Gaia star in the field (down to Gaia's own ~21 mag completeness limit)
# would mean thousands of uninformative noise measurements in a dense field.
# No universal default fits every telescope/exposure combination — set this
# a couple of magnitudes above your own setup's typical detection limit for
# a representative exposure time (see qc.py's snr_median/sky_background on
# good frames for a sense of where that limit actually sits for your gear).
# Not applied to MPC/SkyBot objects — _query_mpc() already filters those by
# MPC_MAG_LIMIT before they ever reach this module.
FORCED_PHOTOMETRY_MAG_LIMIT: float = float(_get("FORCED_PHOTOMETRY_MAG_LIMIT", "20.0"))
# Minimum significance (net_flux / flux_err) for a forced-photometry
# measurement to be reported at all. Below this, the position is treated as
# a genuine non-detection and silently dropped — NOT reported with a faint
# "upper limit" magnitude, since the API's source payload (docs/API.md §2)
# has no field to distinguish a real magnitude from an upper limit; adding
# one is a separate, cross-repo change (observatory-api's schema), not made
# here. A lower bar than blind extraction's SEP_DETECT_THRESH (10.0σ by
# default) is intentional and statistically justified: forced photometry
# tests exactly one hypothesis (a specific known position) rather than
# scanning every independent resolution element in the frame for an unknown
# number of sources, so the "look-elsewhere effect" that forces blind
# extraction's threshold up doesn't apply here.
FORCED_PHOTOMETRY_MIN_SNR: float = float(_get("FORCED_PHOTOMETRY_MIN_SNR", "3.0"))
# A forced measurement asserts "this flux is that catalog star's". When the
# calibrated magnitude (on Gaia's G scale once the colour term is applied)
# disagrees with the star's own G by more than this, the aperture measured
# something else — a galaxy's light, a neighbour's wing, background structure
# — and the recovery is dropped rather than reported. On the 2026-09-22
# IC3322A test run 691 of 760 forced recoveries of G~20 stars (and 317 of
# 776 at G~19) were off by more than 2 mag, and 41 of 93 VARIABLE_STAR alerts
# were built on such measurements. Well-measured stars scatter ~0.25-0.35 mag
# about G, so 1.5 is a ~4-5 sigma cut. A genuinely variable star that moved
# further than this is lost from forced recovery only — blind detection still
# sees it. 0 disables the check.
FORCED_PHOTOMETRY_MAX_CATALOG_DEVIATION_MAG: float = float(
    _get("FORCED_PHOTOMETRY_MAX_CATALOG_DEVIATION_MAG", "1.5")
)

# ---------------------------------------------------------------------------
# Observatory site coordinates (used for topocentric Horizons queries)
# ---------------------------------------------------------------------------
SITE_LAT: float = float(_get("SITE_LAT", "0.0"))   # degrees, positive = North
SITE_LON: float = float(_get("SITE_LON", "0.0"))   # degrees, positive = East
SITE_ELEV: int  = int(_get("SITE_ELEV", "0"))      # metres above sea level

# Budget for a single JPL Horizons ephemeris lookup (modules/ephemeris.py).
# astroquery's Horizons client is fully synchronous and carries no timeout by
# default, so an unresponsive Horizons would otherwise stall the worker
# indefinitely. Applied in two places: as astroquery's own HTTP timeout, so a
# hung request ends the worker thread rather than leaving it occupying a slot
# on asyncio's small shared executor where it would eventually starve every
# other to_thread() caller, and as the outer asyncio.wait_for() ceiling that
# bounds the total call. An ephemeris is supplementary detail on an anomaly
# that has already been classified without it, so giving up is always
# preferable to blocking the frame.
EPHEMERIS_TIMEOUT_SEC: float = float(_get("EPHEMERIS_TIMEOUT_SEC", "30"))

# ---------------------------------------------------------------------------
# Finder charts (modules/finder_chart.py)
# ---------------------------------------------------------------------------
# Set false to skip chart generation entirely (it adds a local render step
# plus two extra API round-trips per alerting-anomaly source).
CHART_ENABLED: bool = _get("CHART_ENABLED", "true").lower() in ("true", "1", "yes")
# Half-width of the per-epoch crop used by the "stamp_strip" style
# (stationary anomalies), in arcseconds. Converted to pixels per-frame using
# that frame's own WCS plate scale.
CHART_STAMP_SIZE_ARCSEC: float = float(_get("CHART_STAMP_SIZE_ARCSEC", "60.0"))
# Cap on the number of epochs drawn on one chart (a longer track is thinned
# to this many, evenly spaced in time, first and last kept) — keeps the rendered image size, and
# the number of local archive FITS files opened per chart, bounded for
# sources with a very long observation history.
CHART_MAX_EPOCHS: int = int(_get("CHART_MAX_EPOCHS", "12"))
# When a source's chart style is "track" or "stamp_strip" (2+ epochs — a
# single-epoch source always gets "before_after", which has no animation
# equivalent), also render and upload an animated GIF alongside the static
# PNG: "track_gif" (cumulative reveal of the motion track, one epoch added
# per frame) or "stamp_strip_gif" (one epoch's own crop per frame — a
# proper "blink" instead of a static side-by-side grid). Independent of
# CHART_ENABLED being true; set false to keep generating only the static
# PNGs. Best-effort like every other chart upload — a GIF render/upload
# failure never affects the PNG's own already-reported result (see
# modules/finder_chart.py's update_charts_for_sources() docstring).
CHART_GIF_ENABLED: bool = _get("CHART_GIF_ENABLED", "true").lower() in ("true", "1", "yes")
# Per-frame display duration of the animated GIF, in milliseconds.
CHART_GIF_FRAME_DURATION_MS: int = int(_get("CHART_GIF_FRAME_DURATION_MS", "700"))
# An epoch captured at a different camera/rotator orientation than the
# chart's own reference epoch (e.g. a meridian flip between sessions) is
# coarse-pre-rotated by the known WCS-derived angle before its crop is drawn
# — "stamp_strip"/"stamp_strip_gif" (a blink comparator across epochs) and
# "track_gif" (a per-frame crop whose orientation must stay stable across
# the whole animation) all rely on this; see modules/finder_chart/_io.py's
# _prerotation_delta_deg() and CLAUDE.md's "camera rotation" discussion.
# "track" needs no equivalent — it only ever displays ONE epoch's own pixel
# data, with every other epoch projected onto it purely as a sky-coordinate
# marker, which is already orientation-independent. Below this many degrees
# of difference, the rotation is skipped — not worth the interpolation cost
# for a negligible angle.
CHART_PREROTATE_MIN_DEG: float = float(_get("CHART_PREROTATE_MIN_DEG", "2.0"))

# ---------------------------------------------------------------------------
# Normalization settings
# ---------------------------------------------------------------------------
# When enabled, normalizes object names (M 51 → M51), filter names (Blue → B),
# frame types (Light Frame → Light), and renames files to standard format.
NORMALIZE_ENABLED: bool = _get("NORMALIZE_ENABLED", "true").lower() in ("true", "1", "yes")

# ---------------------------------------------------------------------------
# Catalog query cache (modules/catalog_matcher/)
# ---------------------------------------------------------------------------
# On-disk cache directory for external catalog query results (Gaia/Simbad/
# 2MASS/Pan-STARRS/MPC), keyed by catalog + sky tile. Backs the in-process
# dict with a persistent store so restarting the pipeline (frequent during
# testing) doesn't throw away query results and re-hit the network for the
# same sky region. Mount this from a host path OUTSIDE the container in
# docker-compose.yml (see CATALOG_CACHE_DIR's volume there) — a path that
# only lives inside the container's writable layer is gone on every restart,
# exactly the case this cache exists to survive. In a non-Docker production
# deployment this is just a plain directory on disk; nothing here depends on
# being containerized.
CATALOG_CACHE_DIR: str = _get("CATALOG_CACHE_DIR", "/cache/catalog")
# How long a cached catalog query result stays valid, in hours. Was a
# hardcoded 1-hour constant in catalog_matcher.py; exposed here so it can be
# tuned (e.g. shortened while iterating on matching logic during testing,
# without editing code) per config.py's "no hardcoded thresholds in modules"
# convention.
CACHE_TTL_HOURS: float = float(_get("CACHE_TTL_HOURS", "1.0"))

# ---------------------------------------------------------------------------
# Watcher batching (watcher.py)
# ---------------------------------------------------------------------------
# How long to wait, after the most recently arrived FITS file, before
# submitting everything buffered so far as one ANALYZE task. Re-armed on
# every new arrival, so a burst of files arriving close together (a bulk
# import) is still submitted as one task rather than one per file; a single
# frame arriving in isolation (a live overnight run) is submitted on its own
# once this quiet period elapses.
WATCHER_DEBOUNCE_SEC: float = float(_get("WATCHER_DEBOUNCE_SEC", "5.0"))
# Flush the pending batch immediately once it reaches this many files,
# instead of waiting out the full debounce window — bounds how large a
# single ANALYZE task can grow during a large bulk import, and means
# progress becomes visible sooner than "one giant task sitting at 0% for a
# long time" would.
WATCHER_MAX_BATCH_SIZE: int = int(_get("WATCHER_MAX_BATCH_SIZE", "200"))
# When true, watcher.py watches FITS_INCOMING with watchdog's PollingObserver
# (periodic directory listing/diff) instead of the platform-native,
# inotify-based Observer. Needed on Docker Desktop for macOS: FITS_INCOMING is
# a bind-mounted host directory there (see docker-compose.yml), and host-side
# changes to a bind mount don't reliably generate inotify events inside the
# Linux container — this is most visible for a bulk directory copy, where the
# new subdirectory's recursive watch can lose the race against files already
# landing inside it, silently dropping their on_created events (real
# incident, 2026-08-11: a whole subdirectory of FITS files copied into
# FITS_INCOMING produced zero "New FITS file detected" log lines and no
# ANALYZE task, even though process_existing_files()'s plain os.walk() at the
# next watcher restart found every one of them). PollingObserver doesn't
# depend on the kernel/FUSE layer delivering change notifications at all, so
# it isn't subject to either failure mode — at the cost of a periodic
# directory listing instead of instant event delivery. Leave false on the
# real observatory server (Linux, local disk, no bind-mount translation
# layer), where the native Observer is more efficient and has no such gap.
WATCHER_USE_POLLING_OBSERVER: bool = _get("WATCHER_USE_POLLING_OBSERVER", "false").lower() in ("true", "1", "yes")
# How often PollingObserver re-lists FITS_INCOMING, in seconds. Only used
# when WATCHER_USE_POLLING_OBSERVER is true. Independent of
# WATCHER_DEBOUNCE_SEC — this is how fast a new file is *noticed*, the
# debounce is how long the watcher then waits before submitting it.
WATCHER_POLLING_INTERVAL_SEC: float = float(_get("WATCHER_POLLING_INTERVAL_SEC", "2.0"))

# ---------------------------------------------------------------------------
# Task queue worker (worker.py)
# ---------------------------------------------------------------------------
# How often the worker polls GET /tasks?status=PENDING when idle, in seconds.
TASK_POLL_INTERVAL_SEC: float = float(_get("TASK_POLL_INTERVAL_SEC", "10.0"))
# Idle polling backs off exponentially (doubling each empty poll) up to this
# ceiling, then holds steady — keeps the API quiet during long idle stretches
# without ever waiting so long that a newly-submitted task sits unnoticed for
# an unreasonable amount of time. Resets to TASK_POLL_INTERVAL_SEC the moment
# a task is found.
TASK_POLL_BACKOFF_MAX_SEC: float = float(_get("TASK_POLL_BACKOFF_MAX_SEC", "60.0"))
# The worker's resident memory (MB) above which it exits between two items,
# the way a SIGTERM stops it (the task in progress goes back to PENDING), and
# Docker's `restart: unless-stopped` starts it afresh. Checked after the
# freed memory is returned to the OS; what is left still grows by ~20 MB per
# frame (not live Python objects, not reclaimed by malloc_trim; 28 GB after
# 1457 frames on 2026-11-20). A frame's own peak stays well below the default. 0 = never.
WORKER_MAX_RSS_MB: float = float(_get("WORKER_MAX_RSS_MB", "8192"))
# How often the worker checks that every online catalog it uses answers
# (modules/catalog_health.py) and reports it to the API's dashboard, in
# seconds; also once right after start. 0 turns the check off.
CATALOG_HEALTH_INTERVAL_SEC: float = float(_get("CATALOG_HEALTH_INTERVAL_SEC", "600"))
# Per-catalog timeout of that check, in seconds (SkyBot takes ~8 s to answer
# even a tiny cone search).
CATALOG_HEALTH_TIMEOUT_SEC: float = float(_get("CATALOG_HEALTH_TIMEOUT_SEC", "20"))

# A frame matched while a catalog did not answer comes out DEGRADED and has
# to be analysed again (2026-11-15: 209 frames during a Gaia DR3 outage).
# Instead, when one of CATALOG_OUTAGE_WAIT_FOR fails (every configured source
# of it), an ANALYZE item registers nothing and the worker waits — checking
# the catalogs (modules/catalog_health.py) every CATALOG_OUTAGE_RETRY_SEC and
# reporting the wait to the API — then analyses the frame again. 0 = no wait:
# the frame is registered DEGRADED, as before.
CATALOG_OUTAGE_RETRY_SEC: float = float(_get("CATALOG_OUTAGE_RETRY_SEC", "300"))
# The catalogs worth waiting for, by the names of POST /frames'
# processing.catalogs (MPC = SkyBot/JPL, whichever MPC_SOURCES lists).
CATALOG_OUTAGE_WAIT_FOR: tuple[str, ...] = tuple(
    name.strip()
    for name in _get("CATALOG_OUTAGE_WAIT_FOR", "Simbad,Gaia DR3,2MASS,Pan-STARRS,MPC").split(",")
    if name.strip()
)
# A catalog that fails for one frame while its check says it answers is that
# frame's problem (a dense field timing out on a slow mirror), not an outage:
# the frame is tried this many more times, then registered DEGRADED.
CATALOG_OUTAGE_FRAME_RETRIES: int = int(_get("CATALOG_OUTAGE_FRAME_RETRIES", "2"))

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
# Log verbosity level. Valid values: DEBUG, INFO, WARNING, ERROR.
# Use INFO for normal operation; DEBUG for troubleshooting.
LOG_LEVEL: str = _get("LOG_LEVEL", "INFO").upper()
# Directory for the persistent log files (`watcher.log`, `worker.log`), written
# alongside stderr by logging_setup.py. Empty = stderr only. docker-compose.yml
# sets it to /logs and bind-mounts ${HOST_DATA_DIR}/logs there, so the history
# survives container restarts and recreates (Docker's own log does not).
LOG_DIR: str = _get("LOG_DIR", "")
# Each file is rotated at this size; LOG_FILE_BACKUP_COUNT older files are kept
# (`worker.log.1` … `.N`), so one service never uses more than
# LOG_FILE_MAX_MB × (LOG_FILE_BACKUP_COUNT + 1) of disk.
LOG_FILE_MAX_MB: float = float(_get("LOG_FILE_MAX_MB", "20"))
LOG_FILE_BACKUP_COUNT: int = int(_get("LOG_FILE_BACKUP_COUNT", "10"))


# ---------------------------------------------------------------------------
# Remote settings overlay
# ---------------------------------------------------------------------------
# Registry of config parameters that the API's GET /settings endpoint can
# override at startup.  Maps param name → (python type, cast function).
# Only parameters listed here are accepted from the remote side — API_KEY,
# paths, and other security-/deployment-sensitive values are deliberately
# excluded.  Values arrive as strings from the API (the settings table stores
# everything as text); the cast function converts them to the correct Python
# type, matching the same conversion each _get() call above already applies.
_OVERRIDABLE: dict[str, type] = {
    # QC thresholds
    "QC_FWHM_MAX_ARCSEC": float,
    "QC_ELONGATION_MAX": float,
    "QC_DOUBLED_STARS_MAX_SHARE": float,
    "QC_SNR_MIN": float,
    "QC_STARS_MIN": int,
    "QC_SKY_BACKGROUND_MAX": float,
    "QC_STARS_MIN_NARROWBAND": int,
    # Star detection filtering
    "STAR_FWHM_MIN_PX": float,
    "STAR_FWHM_MAX_ARCSEC": float,
    "STAR_ELONGATION_MAX": float,
    "SOURCES_ALL_ELONGATION_MAX": float,
    "STAR_SNR_MIN": float,
    # SEP extraction
    "SEP_DETECT_THRESH": float,
    "SEP_MIN_AREA": int,
    # Streak masking
    "STREAK_DETECT_SIGMA": float,
    "STREAK_ELONGATION_MIN": float,
    "STREAK_MIN_LENGTH_ARCSEC": float,
    "STREAK_MASK_DILATE_ARCSEC": float,
    # Saturation
    "SATURATION_ADU": float,
    "SATURATION_MASK_RADIUS_ARCSEC": float,
    "SATURATED_HALO_RADIUS_FWHM": float,
    # Cross-matching
    "PHOTOMETRY_COLOR_TERM_ENABLED": None,  # special: bool from string
    "PHOTOMETRY_COLOR_TERMS": None,  # special: "FILTER:k" pairs
    "PHOTOMETRY_COLOR_TERM_MIN_REFS": int,
    "PHOTOMETRY_COLOR_TERM_MIN_SPAN": float,
    "PHOTOMETRY_COLOR_TERM_MAX": float,
    "PHOTOMETRY_REF_MAX_RUWE": float,
    "PHOTOMETRY_MAX_ZERO_POINT_ERR": float,
    "PHOTOMETRY_SKY_SIGMA_CLIP": float,
    "PHOTOMETRY_MIN_SNR": float,
    "PHOTOMETRY_GAIN_E_PER_ADU": None,  # special: float, blank → None
    "FORCED_PHOTOMETRY_BLEND_FWHM": float,
    "ASTROMETRY_PIXEL_SCALE_MIN_ARCSEC": float,
    "ASTROMETRY_PIXEL_SCALE_MAX_ARCSEC": float,
    "ASTROMETRY_SIP_MAX_DISPLACEMENT_FRAC": float,
    "ASTROMETRY_GAIA_CHECK_MIN_SHARE": float,
    "ASTROMETRY_GAIA_CHECK_MIN_GAIN": float,
    "API_RECOVERY_MAX_ATTEMPTS": int,
    "API_OUTAGE_RETRY_SEC": float,
    "API_SOURCES_TIMEOUT_SEC": float,
    "HISTORY_BATCH_MAX_POSITIONS": int,
    "MATCH_CONE_ARCSEC": float,
    "GAIA_MAX_STARS": int,
    "MOVING_CONE_ARCSEC": float,
    "MOVING_RATE_ARCSEC_PER_MIN": float,
    "MOVING_CONE_MAX_ARCSEC": float,
    "MOVING_EXTEND_MAX_GAP_MIN": float,
    "ALERT_CONFIRM_WINDOW_MIN": float,
    "SUSPECT_FRAME_MAG": float,
    "SUSPECT_FRAME_MIN_SOURCES": int,
    "SUBTRACTION_DIFFUSE_FWHM_RATIO": float,
    "FRAME_ARTIFACT_MIN_SOURCES": int,
    "DELTA_MAG_ALERT": float,
    "VARIABILITY_MIN_EPOCHS": int,
    "VARIABILITY_SIGMA": float,
    "VARIABILITY_CONFIRM_EPOCHS": int,
    "VARIABILITY_MAX_MAG_ERR": float,
    "VARIABILITY_MAX_FWHM_RATIO": float,
    "MPC_MAG_LIMIT": float,
    # Edge geometry
    "EDGE_MARGIN_FRAC": float,
    "SPACE_DEBRIS_ELONGATION_MIN": float,
    "SPACE_DEBRIS_EDGE_ELONGATION_MIN": float,
    # Image subtraction
    "SUBTRACTION_MIN_FRAMES": int,
    "SUBTRACTION_DETECT_SIGMA": float,
    "SUBTRACTION_PREROTATE_MIN_DEG": float,
    "SUBTRACTION_REF_MAX_FWHM_RATIO": float,
    "SUBTRACTION_REF_MAX_SCALE_DIFF": float,
    "SUBTRACTION_EDGE_ELONGATION_MAX": float,
    "SUBTRACTION_EDGE_SNR_MIN": float,
    "SUBTRACTION_HOT_PIXEL_MIN_SPREAD": float,
    "SUBTRACTION_RESIDUAL_RADIUS_FWHM": float,
    "SUBTRACTION_RESIDUAL_MAX_DMAG": float,
    "SUBTRACTION_RESIDUAL_MAX_FAINTER_DMAG": float,
    "SUBTRACTION_NOISE_CORR_MAX": float,
    # Forced photometry
    "FORCED_PHOTOMETRY_ENABLED": None,  # special: bool from string
    "FORCED_PHOTOMETRY_MAG_LIMIT": float,
    "FORCED_PHOTOMETRY_MIN_SNR": float,
    "FORCED_PHOTOMETRY_MAX_CATALOG_DEVIATION_MAG": float,
    # Observatory site
    "SITE_LAT": float,
    "SITE_LON": float,
    "SITE_ELEV": int,
    # Finder charts
    "CHART_ENABLED": None,  # special: bool from string
    "CHART_STAMP_SIZE_ARCSEC": float,
    "CHART_MAX_EPOCHS": int,
    "CHART_GIF_ENABLED": None,  # special: bool from string
    "CHART_GIF_FRAME_DURATION_MS": int,
    "CHART_PREROTATE_MIN_DEG": float,
    # Normalization
    "NORMALIZE_ENABLED": None,  # special: bool from string
    # Catalog cache
    "CACHE_TTL_HOURS": float,
    # Watcher batching
    "WATCHER_DEBOUNCE_SEC": float,
    "WATCHER_MAX_BATCH_SIZE": int,
    # Worker polling
    "TASK_POLL_INTERVAL_SEC": float,
    "TASK_POLL_BACKOFF_MAX_SEC": float,
    "CATALOG_HEALTH_INTERVAL_SEC": float,
    "CATALOG_HEALTH_TIMEOUT_SEC": float,
    "CATALOG_OUTAGE_RETRY_SEC": float,
    "CATALOG_OUTAGE_FRAME_RETRIES": int,
    # Logging
    "LOG_LEVEL": None,  # special: str.upper()
    # ASTAP
    "ASTAP_FOV_HINT": float,
    "ASTAP_RETRY_WIDE_SEARCH": None,  # special: bool from string
    "ASTAP_RETRY_FULL_RESOLUTION": None,  # special: bool from string
    "ASTAP_WIDE_SEARCH_RADIUS_DEG": float,
    "ASTAP_TIMEOUT_SEC": float,
    "ASTAP_WIDE_SEARCH_TIMEOUT_SEC": float,
    # Ephemeris
    "EPHEMERIS_TIMEOUT_SEC": float,
    # Narrowband filters
    "NARROWBAND_FILTERS": None,  # special: frozenset from CSV
}

_BOOL_KEYS = {
    "CHART_ENABLED", "CHART_GIF_ENABLED", "NORMALIZE_ENABLED",
    "FORCED_PHOTOMETRY_ENABLED", "ASTAP_RETRY_WIDE_SEARCH", "ASTAP_RETRY_FULL_RESOLUTION",
    "PHOTOMETRY_COLOR_TERM_ENABLED",
}


def _cast_value(name: str, raw: str) -> object:
    """Convert a raw string value from the API into the correct Python type."""
    if name in _BOOL_KEYS:
        return raw.strip().lower() in ("true", "1", "yes")
    if name == "LOG_LEVEL":
        return raw.strip().upper()
    if name == "NARROWBAND_FILTERS":
        return frozenset(f.strip() for f in raw.split(",") if f.strip())
    if name == "PHOTOMETRY_COLOR_TERMS":
        return _parse_color_terms(raw)
    if name == "PHOTOMETRY_GAIN_E_PER_ADU":
        # Blank means "not configured — use the frame's own EGAIN/GAIN",
        # exactly as the definition-time parse above treats it.
        return float(raw) if raw.strip() else None
    typ = _OVERRIDABLE[name]
    return typ(raw)


def apply_remote_settings(settings: dict[str, str]) -> int:
    """
    Override module-level config globals with values from the API.

    Parameters
    ----------
    settings:
        Flat ``{param_name: string_value}`` dict as returned by
        ``GET /settings`` (the ``data`` field of the response).

    Returns
    -------
    int
        Number of parameters successfully applied.
    """
    import logging
    _logger = logging.getLogger(__name__)

    applied = 0
    for name, raw in settings.items():
        if name not in _OVERRIDABLE:
            _logger.debug("Remote setting '%s' is not overridable — skipped", name)
            continue
        try:
            value = _cast_value(name, str(raw))
            globals()[name] = value
            _logger.info("Remote setting applied: %s = %r", name, value)
            applied += 1
        except (ValueError, TypeError) as exc:
            _logger.warning(
                "Remote setting '%s' has invalid value '%s': %s — keeping default",
                name, raw, exc,
            )
    return applied
