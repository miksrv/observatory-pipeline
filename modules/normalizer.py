"""
modules/normalizer.py — Normalize FITS header values and filenames.

This module provides consistent normalization for:
- Object names (M51, M 51, M_51 → M51)
- Filter names (Blue, BLUE, B → B)
- Frame types (Light Frame, light, LIGHT → Light)
- Filenames → standardized format

All functions preserve original values alongside normalized versions
so that nothing is lost.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime
from typing import Any

import config
from modules import archive_layout

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Object name normalization
# ---------------------------------------------------------------------------

MESSIER_PATTERN = re.compile(r"^M[_\s\-]*(\d+)$", re.IGNORECASE)
CALDWELL_PATTERN = re.compile(r"^C[_\s\-]*(\d+)$", re.IGNORECASE)
SH2_PATTERN = re.compile(r"^SH2?[_\s\-]*(\d+)$", re.IGNORECASE)
ABELL_PATTERN = re.compile(r"^ABELL[_\s\-]*(\d+)$", re.IGNORECASE)
# The bare "A39" shorthand for Abell 39, which observers and planetarium
# software use interchangeably with the long form. Left unrecognized, the same
# physical object arrived under two different object_names across sessions and
# its frames split across two archive directories — the same failure mode as
# H4, with the same consequence for subtraction's history (audit 2026-08-18,
# finding M10).
#
# The number must stand alone, with nothing after it. That is what keeps an
# old-style minor planet designation out: "A807 FA" is the 1807 discovery
# A807 FA, not Abell 807, and the trailing letter group is exactly what
# distinguishes them (the repo's own Vesta test data is filed under
# "Vesta_A807_FA"). The range bound is the second guard — the Abell cluster
# catalog ends at 2712.
ABELL_SHORTHAND_PATTERN = re.compile(r"^A[_\s\-]*(\d{1,4})$", re.IGNORECASE)
_ABELL_MAX_NUMBER = 2712

# General catalog pattern: PREFIX[_\s-]*NUMBER → PREFIX_UPPER + NUMBER
# Abell is excluded here and handled by ABELL_PATTERN above (mixed-case output).
_CATALOG_PATTERN = re.compile(
    r"^(NGC|IC|UGC|PGC|MCG|Mrk|Arp|VCC|ESO|UGCA)[_\s\-]*(\d+(?:[_\s\-]\d+)*)$",
    re.IGNORECASE,
)

# OBJECT values that only say "no target was set" — capture software writes
# them as defaults (2 M33 frames of 2020-08-25 carry `OBJECT = 'Unknown'`).
# They are treated as a missing OBJECT, so pipeline.py's filename fallback
# runs. `_unknown` is fits_header.sanitize_object_name()'s own "missing"
# sentinel: stripped of its underscore below, it became `UNKNOWN`, which the
# pipeline no longer recognised as missing — all 59 M33 frames of 2023 (no
# OBJECT card) were archived under `UNKNOWN/` instead of `M33/`.
_PLACEHOLDER_OBJECT_NAMES: frozenset[str] = frozenset({"unknown", "_unknown"})

# A catalog prefix a capture program wrote as its own filename token
# (`M_33_Light_…`, `NGC_6946_Light_…`) — see extract_object_from_filename().
_CATALOG_PREFIX_TOKEN_RE = re.compile(r"^(?:[A-Za-z]+|SH2)$", re.IGNORECASE)


def _is_catalog_designation(name: str) -> bool:
    """
    True if *name* is a catalog designation normalize_object_name() knows,
    within the catalog's range where it is a short one (Messier 110,
    Caldwell 109, Abell 2712) — `M_300_…` is an exposure time, not M300.
    """
    for pattern, max_number in (
        (MESSIER_PATTERN, 110),
        (CALDWELL_PATTERN, 109),
        (ABELL_SHORTHAND_PATTERN, _ABELL_MAX_NUMBER),
    ):
        if (match := pattern.match(name)) is not None:
            return int(match.group(1)) <= max_number
    return any(pattern.match(name) for pattern in (SH2_PATTERN, ABELL_PATTERN, _CATALOG_PATTERN))


def normalize_object_name(raw_name: Any) -> tuple[str, str]:
    """
    Normalize an object name to a standard format.

    Returns:
        (normalized_name, raw_name)

    Examples:
        "M 51" → ("M51", "M 51")
        "m_51" → ("M51", "m_51")
        "NGC 1234" → ("NGC1234", "NGC 1234")
        "UGC_6930" → ("UGC6930", "UGC_6930")
        "ugc 6930" → ("UGC6930", "ugc 6930")
        "Mrk_501" → ("MRK501", "Mrk_501")
        "Arp_220" → ("ARP220", "Arp_220")
        "Abell_1" → ("Abell1", "Abell_1")
        "A39" → ("Abell39", "A39")
        "Andromeda Galaxy" → ("Andromeda_Galaxy", "Andromeda Galaxy")
    """
    if raw_name is None:
        return ("_UNKNOWN", None)

    raw_str = str(raw_name).strip()
    if not raw_str:
        return ("_UNKNOWN", None)
    if raw_str.lower() in _PLACEHOLDER_OBJECT_NAMES:
        return ("_UNKNOWN", raw_str)

    match = MESSIER_PATTERN.match(raw_str)
    if match:
        return (f"M{match.group(1)}", raw_str)

    match = CALDWELL_PATTERN.match(raw_str)
    if match:
        return (f"C{match.group(1)}", raw_str)

    match = SH2_PATTERN.match(raw_str)
    if match:
        return (f"SH2-{match.group(1)}", raw_str)

    match = ABELL_PATTERN.match(raw_str)
    if match:
        return (f"Abell{match.group(1)}", raw_str)

    match = ABELL_SHORTHAND_PATTERN.match(raw_str)
    if match and int(match.group(1)) <= _ABELL_MAX_NUMBER:
        return (f"Abell{int(match.group(1))}", raw_str)

    match = _CATALOG_PATTERN.match(raw_str)
    if match:
        prefix = match.group(1).upper()
        number = re.sub(r"[_\s\-]", "", match.group(2))
        return (f"{prefix}{number}", raw_str)

    normalized = raw_str.replace(" ", "_")
    normalized = re.sub(r"[^A-Za-z0-9_\-+]", "", normalized)
    normalized = re.sub(r"_+", "_", normalized)
    normalized = normalized.strip("_")

    if not normalized:
        return ("_UNKNOWN", raw_str)

    return (normalized, raw_str)


def extract_object_from_filename(filename: str) -> str:
    """
    Extract and normalize an object name from a FITS filename.

    Used as a fallback when the OBJECT FITS header is missing or empty.
    Splits on underscores and collects parts until a frame-type keyword or
    a pure-digit segment (exposure time) is encountered.

    The pure-digit rule deliberately does not apply to the FIRST segment: a
    numbered minor planet ("4_Vesta", "433_Eros") or star ("61_Cygni") starts
    with its own number, and treating that as an exposure time collected
    nothing at all and archived the frame under "_UNKNOWN" instead of its real
    object directory — which in turn breaks history continuity for
    modules/subtraction.py, since that object never accumulates
    SUBTRACTION_MIN_FRAMES in one place (audit 2026-08-18, finding H4). An
    exposure time is never the leading token of a filename in any convention
    this pipeline has seen, so nothing is lost by exempting it.

    Returns:
        Normalized object name, or "_UNKNOWN" if nothing usable is found.

    Examples:
        "UGC6930_Light_Luminance_300_secs_2021-...fits" → "UGC6930"
        "M51_L_L_60_2024-...fits" → "M51"
        "Andromeda_Galaxy_Light_L_300_2024-...fits" → "Andromeda_Galaxy"
        "NGC1234_Dark_300_2024-...fits" → "NGC1234"
        "4_Vesta_Light_L_120_2024-...fits" → "4_Vesta"
        "61_Cygni_Light_V_60_2024-...fits" → "61_Cygni"
        "M_33_Light_O_600_secs_2023-...fits" → "M33"
    """
    _FRAME_TYPE_KEYWORDS: frozenset[str] = frozenset({
        "light", "dark", "flat", "bias",
        "l", "d", "f", "b",
        "lightframe", "darkframe", "flatframe", "biasframe",
        "science", "calibration", "object",
    })

    stem = re.sub(r"\.(fits|fit)$", "", filename, flags=re.IGNORECASE)
    parts = stem.split("_")

    collected: list[str] = []
    for index, part in enumerate(parts):
        # A binning token ("M_33_2x2_Light_…") ends the name like a frame type.
        if part.lower() in _FRAME_TYPE_KEYWORDS or _BINNING_TOKEN_RE.match(part):
            break
        if re.fullmatch(r"\d+", part):
            # A number in the leading position, immediately followed by a
            # segment that STARTS with a letter, is a numbered object's own
            # designation ("4_Vesta", "433_Eros", "61_Cygni") rather than an
            # exposure time — that is the whole shape of such a name. The
            # "starts with" test matters: a timestamp segment
            # ("2024-03-15T22-01-34") contains letters too, so a filename that
            # really does lead with an exposure time still terminates
            # collection here and falls back to "_UNKNOWN" exactly as before.
            is_designation = (
                index == 0
                and len(parts) > 1
                and re.match(r"[A-Za-z]", parts[1]) is not None
            )
            # A catalog prefix written as a token of its own ("M_33",
            # "NGC_6946") is followed by its number: the 2023 M33 frames
            # arrived as `M_33_Light_O_600_secs_…` with no OBJECT card and
            # this collected only "M". Only directly after a lone prefix —
            # "NGC_7331_300" must still stop at the exposure time.
            is_catalog_number = (
                len(collected) == 1
                and _CATALOG_PREFIX_TOKEN_RE.match(collected[0]) is not None
                and _is_catalog_designation(f"{collected[0]}_{part}")
            )
            if not (is_designation or is_catalog_number):
                break
        collected.append(part)

    if not collected:
        return "_UNKNOWN"

    candidate = "_".join(collected)
    normalized, _ = normalize_object_name(candidate)
    return normalized


# ---------------------------------------------------------------------------
# Filter name normalization
# ---------------------------------------------------------------------------

FILTER_MAP = {
    # Luminance
    "luminance": "L",
    "lum": "L",
    "l": "L",
    "clear": "L",
    "clr": "L",

    # One-shot colour: an unfiltered Bayer camera, reduced to a luminance-like
    # mono frame by modules/cfa.py (which also writes FILTER='OSC' when the
    # capture software recorded none). Broadband, and deliberately not "L":
    # the bandpass is the sensor's R+2G+B response, so subtraction must not
    # stack it with a mono camera's luminance frames, and a colour term
    # calibrated for one must not be applied to the other.
    "osc": "OSC",
    "cfa": "OSC",
    "rgb": "OSC",
    "color": "OSC",
    "colour": "OSC",
    "one-shot color": "OSC",
    "one-shot colour": "OSC",

    # Red
    "red": "R",
    "r": "R",

    # Green
    "green": "G",
    "g": "G",

    # Blue
    "blue": "B",
    "b": "B",

    # Hydrogen-alpha
    "ha": "Ha",
    # A bare "H" is a filter-wheel slot name (ASI6200MM 2023-2024 nebula frames:
    # `FILTER = 'H'` beside 'Ha'/'OIII'/'SII'). The near-IR H band (1.6 µm) is
    # out of a silicon sensor's range, so it cannot mean that here.
    "h": "Ha",
    "h-alpha": "Ha",
    "halpha": "Ha",
    "hydrogen-alpha": "Ha",
    "h_alpha": "Ha",
    "hydrogen alpha": "Ha",

    # Oxygen III
    "oiii": "OIII",
    "o": "OIII",  # INDI/Ekos filter-wheel slot names (M33 2023: `FILTER = 'O'`)
    "o3": "OIII",
    "o-iii": "OIII",
    "oxygen-iii": "OIII",
    "oxygen iii": "OIII",
    "[oiii]": "OIII",

    # Sulfur II
    "sii": "SII",
    "s": "SII",
    "s2": "SII",
    "s-ii": "SII",
    "sulfur-ii": "SII",
    "sulfur ii": "SII",
    "[sii]": "SII",

    # Nitrogen II
    "nii": "NII",
    "n2": "NII",
    "n-ii": "NII",
    "nitrogen-ii": "NII",
    "[nii]": "NII",

    # Multi-band filters for one-shot-colour cameras. Each passes two or
    # three emission lines and blocks everything between them, so it is as
    # narrow as a single-line filter where stars are concerned — the QC
    # star-count floor and the Gaia zero-point both have to treat it that way
    # (audit 2026-08-18, finding M9). Each keeps a token of its own rather
    # than collapsing into one "multiband": modules/subtraction.py matches its
    # reference stack on this field, and an L-eXtreme frame is not a
    # substitute for an L-eNhance one.
    "l-enhance": "LeNhance",
    "lenhance": "LeNhance",
    "l enhance": "LeNhance",
    "l-extreme": "LeXtreme",
    "lextreme": "LeXtreme",
    "l extreme": "LeXtreme",
    "l-ultimate": "LuLtimate",
    "lultimate": "LuLtimate",
    "l-ultimate 3nm": "LuLtimate",
    "nbz": "NBZ",
    "idas nbz": "NBZ",
    "nbz uhs": "NBZ",
    "quad band": "QuadBand",
    "quad-band": "QuadBand",
    "quadband": "QuadBand",
    "alp-t": "QuadBand",
    "alpt": "QuadBand",
    "tri band": "TriBand",
    "tri-band": "TriBand",
    "triband": "TriBand",
    "triad": "TriBand",
    "duo band": "DuoBand",
    "duo-band": "DuoBand",
    "duoband": "DuoBand",
    "dual band": "DuoBand",
    "dual-band": "DuoBand",
    "dualband": "DuoBand",

    # Standard photometric filters (Johnson-Cousins)
    "u": "U",
    "v": "V",
    "i": "I",
    "u'": "u'",
    "g'": "g'",
    "r'": "r'",
    "i'": "i'",
    "z'": "z'",
}


def normalize_filter_name(raw_filter: Any) -> tuple[str | None, str | None]:
    """
    Normalize a filter name to a standard short form.

    Returns:
        (normalized_filter, raw_filter)

    Examples:
        "Blue" → ("B", "Blue")
        "Luminance" → ("L", "Luminance")
        "H-Alpha" → ("Ha", "H-Alpha")
        "OIII" → ("OIII", "OIII")
        None → (None, None)
    """
    if raw_filter is None:
        return (None, None)

    raw_str = str(raw_filter).strip()
    if not raw_str:
        return (None, None)

    lookup_key = raw_str.lower()
    if lookup_key in FILTER_MAP:
        return (FILTER_MAP[lookup_key], raw_str)

    cleaned = re.sub(r"\s*filter$", "", raw_str, flags=re.IGNORECASE)
    lookup_key = cleaned.lower()
    if lookup_key in FILTER_MAP:
        return (FILTER_MAP[lookup_key], raw_str)

    return (raw_str, raw_str)


# Tokens after which a capture program's filename names the filter
# (`M_51_Light_R_300_secs_…`, `…_Flat_Ha_…`), and the binning token some put
# in between (`M_51_Light_2x2_R_…`).
_FILENAME_FILTER_ANCHORS: frozenset[str] = frozenset({"light", "flat"})
_BINNING_TOKEN_RE = re.compile(r"^\d+x\d+$", re.IGNORECASE)


def known_filter(token: Any) -> str | None:
    """
    The canonical filter name for *token* if it is one FILTER_MAP knows
    (an alias or a canonical name itself), else None — never the raw token,
    unlike normalize_filter_name(): a guess from a filename must be a filter.
    """
    if token is None:
        return None
    text = str(token).strip()
    if not text:
        return None
    if text.lower() in FILTER_MAP:
        return FILTER_MAP[text.lower()]
    return text if text in set(FILTER_MAP.values()) else None


def extract_filter_from_path(fits_path: str) -> str | None:
    """
    The filter a capture program recorded in the file's name or directory
    when it left the FILTER header empty — the fallback for such frames.

    Some setups write the filter only into the path: 177 M51 frames of
    2022-05 arrived as `M_51/Light/L/M_51_Light_L_300_secs_….fits` with no
    FILTER card, were archived under `NONE` and so never took part in a
    same-filter magnitude comparison or reference stack.

    Order: the token after `Light`/`Flat` in the filename (a binning token
    such as `2x2` skipped), then the name of the directory the file sits in.
    Only a name FILTER_MAP knows is accepted (known_filter()); otherwise None.
    """
    import os  # noqa: PLC0415

    stem = re.sub(r"\.(fits|fit|fts)$", "", os.path.basename(fits_path), flags=re.IGNORECASE)
    parts = stem.split("_")
    for i, part in enumerate(parts):
        if part.lower() not in _FILENAME_FILTER_ANCHORS:
            continue
        rest = [p for p in parts[i + 1:] if not _BINNING_TOKEN_RE.match(p)]
        if rest and (found := known_filter(rest[0])) is not None:
            return found
        break
    return known_filter(os.path.basename(os.path.dirname(fits_path)))


def update_fits_filter_header(fits_path: str, filter_name: str) -> None:
    """
    Record a filter taken from the file's path in its FILTER card, marked as
    such, so every later reader of the archived file sees it. All I/O
    exceptions are caught and logged.
    """
    try:
        from astropy.io import fits as astropy_fits  # noqa: PLC0415

        with astropy_fits.open(fits_path, mode="update", output_verify="silentfix") as hdul:
            hdul[0].header["FILTER"] = (filter_name, "from the file name; header had none")
    except Exception as exc:
        logger.warning("Could not write FILTER header in %s: %s", fits_path, exc)


def is_narrowband(raw_filter: Any) -> bool:
    """
    Return True if a (possibly raw, un-normalized) filter value is one of
    config.NARROWBAND_FILTERS — an emission-line filter (Hα/[OIII]/[SII]/
    [NII] by default) too narrow to carry a representative star sample or a
    trustworthy Gaia DR3 zero-point (see CLAUDE.md's "Filters — real
    astronomy context").

    Normalizes *raw_filter* first so this gives the right answer regardless
    of NORMALIZE_ENABLED or the capture software's own spelling — "H-Alpha",
    "[OIII]", and "Ha" must all compare equal to config.NARROWBAND_FILTERS'
    canonical short codes. False for None/unknown/broadband filters.
    """
    normalized, _ = normalize_filter_name(raw_filter)
    if normalized is None:
        return False
    return normalized in config.NARROWBAND_FILTERS


# ---------------------------------------------------------------------------
# Frame type normalization
# ---------------------------------------------------------------------------

FRAME_TYPE_MAP = {
    # Light frames
    "light": "Light",
    "light frame": "Light",
    "lightframe": "Light",
    "object": "Light",
    "science": "Light",

    # Dark frames
    "dark": "Dark",
    "dark frame": "Dark",
    "darkframe": "Dark",

    # Flat frames
    "flat": "Flat",
    "flat frame": "Flat",
    "flatframe": "Flat",
    "flat field": "Flat",
    "skyflat": "Flat",
    "domeflat": "Flat",

    # Bias frames
    "bias": "Bias",
    "bias frame": "Bias",
    "biasframe": "Bias",
    "zero": "Bias",
    "offset": "Bias",
}


def normalize_frame_type(raw_type: Any) -> tuple[str | None, str | None]:
    """
    Normalize a frame type (IMAGETYP) to a standard form.

    Returns:
        (normalized_type, raw_type)

    Examples:
        "Light Frame" → ("Light", "Light Frame")
        "dark" → ("Dark", "dark")
        "BIAS" → ("Bias", "BIAS")
    """
    if raw_type is None:
        return (None, None)

    raw_str = str(raw_type).strip()
    if not raw_str:
        return (None, None)

    lookup_key = raw_str.lower()
    if lookup_key in FRAME_TYPE_MAP:
        return (FRAME_TYPE_MAP[lookup_key], raw_str)

    return (raw_str, raw_str)


# ---------------------------------------------------------------------------
# Filename normalization
# ---------------------------------------------------------------------------


def generate_normalized_filename(
    object_name: str,
    frame_type: str | None,
    filter_name: str | None,
    exptime: float | None,
    obs_time: str | None,
    sequence_num: int | None = None,
    camera: str | None = None,
) -> str:
    """
    Generate a standardized filename from FITS metadata.

    Format:
        Light: {Object}_Light_{Filter}_{Exptime}_{DateTime}[_{Seq}].fits
        Flat:  {Camera}_Flat_{Filter}_{Exptime}_{DateTime}[_{Seq}].fits
        Dark:  {Camera}_Dark_{Exptime}_{DateTime}[_{Seq}].fits
        Bias:  {Camera}_Bias_{Exptime}_{DateTime}[_{Seq}].fits

    A missing filter is written as `NONE`. Calibration frames are named
    after the camera (`INSTRUME`, `_UNKNOWN` when missing), not the object:
    they are archived under `_calibration/` (modules/archive_layout.py), and
    `M51_Dark_300_…` says nothing about which camera it fits. A flat is taken
    through a filter and is valid only for that one, so it carries the filter
    field too; darks and biases are filter-independent.

    Examples:
        M45_Light_B_60_2020-10-15T01-24-51.fits
        M51_Light_NONE_300_2024-03-15T22-01-34.fits
        NGC1234_Light_L_120_2024-03-15T22-01-34_001.fits
        ASI1600MM_Dark_300_2024-03-15T22-01-34.fits
        ASI1600MM_Flat_Ha_3_2024-03-15T18-02-10.fits

    Returns:
        Normalized filename string
    """
    parts: list[str] = []

    if archive_layout.is_calibration(frame_type):
        parts.append(archive_layout.camera_token(camera))
    else:
        parts.append(object_name or "_UNKNOWN")

    if frame_type:
        parts.append(frame_type)

    # Flats carry the filter as well as Lights. A flat is taken THROUGH a
    # filter and is only valid for that one, so a multi-filter flat sequence
    # of the same camera, exposure and second produced identical filenames
    # and the later file overwrote the earlier one (audit 2026-08-18, finding
    # M11). A missing filter is the NONE token rather than an absent field,
    # so the filter is always at the same position.
    if frame_type in ("Light", "Flat"):
        parts.append(archive_layout.filter_token(filter_name))

    if exptime is not None:
        if exptime == int(exptime):
            parts.append(str(int(exptime)))
        else:
            parts.append(f"{exptime:.1f}")

    if obs_time:
        dt_str = obs_time.replace(":", "-")
        dt_str = re.sub(r"\.\d+", "", dt_str)
        parts.append(dt_str)
    else:
        parts.append(datetime.utcnow().strftime("%Y-%m-%dT%H-%M-%S"))

    if sequence_num is not None:
        parts.append(f"{sequence_num:03d}")

    return "_".join(parts) + ".fits"


def sanitize_for_filesystem(name: str) -> str:
    r"""
    Make a string safe for use as a directory or file name.

    - Replaces spaces with underscores
    - Removes characters not in [A-Za-z0-9_\-+.]
    - Collapses multiple underscores
    - Strips leading/trailing underscores
    """
    if not name:
        return "_UNKNOWN"

    result = name.replace(" ", "_")
    result = re.sub(r"[^A-Za-z0-9_\-+.]", "", result)
    result = re.sub(r"_+", "_", result)
    result = result.strip("_")

    return result if result else "_UNKNOWN"


def update_fits_object_header(fits_path: str, normalized_name: str) -> None:
    """
    Write a normalized object name back into the FITS file header.

    Tries OBJECT, OBJNAME, TARGET in order — updates the first one found.
    If none exist, adds OBJECT. All I/O exceptions are caught and logged.
    """
    try:
        from astropy.io import fits as astropy_fits  # noqa: PLC0415

        with astropy_fits.open(fits_path, mode="update", output_verify="silentfix") as hdul:
            header = hdul[0].header
            for keyword in ("OBJECT", "OBJNAME", "TARGET"):
                if keyword in header:
                    header[keyword] = normalized_name
                    return
            header["OBJECT"] = normalized_name
    except Exception as exc:
        logger.warning("Could not update FITS OBJECT header in %s: %s", fits_path, exc)


# ---------------------------------------------------------------------------
# Batch normalization helper
# ---------------------------------------------------------------------------


def normalize_headers(raw_headers: dict) -> dict:
    """
    Normalize key fields in a headers dict in-place.

    Takes the output from fits_header.extract_headers() and normalizes:
    - object_name: "M 51" → "M51"
    - observation.object: "M 51" → "M51"
    - observation.filter: "Blue" → "B"
    - observation.frame_type: "Light Frame" → "Light"

    Original values are replaced with normalized versions.

    Returns:
        The same dict with normalized values
    """
    obj_norm, _ = normalize_object_name(raw_headers.get("object_name"))
    raw_headers["object_name"] = obj_norm

    observation = raw_headers.get("observation", {})
    if observation:
        if observation.get("object"):
            obj_obs_norm, _ = normalize_object_name(observation.get("object"))
            # A placeholder ("Unknown") is no object — None, as for a missing card.
            observation["object"] = None if obj_obs_norm == "_UNKNOWN" else obj_obs_norm

        filt_norm, _ = normalize_filter_name(observation.get("filter"))
        observation["filter"] = filt_norm

        ft_norm, _ = normalize_frame_type(observation.get("frame_type"))
        observation["frame_type"] = ft_norm

    return raw_headers
