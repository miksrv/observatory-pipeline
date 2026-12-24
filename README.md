# Observatory FITS Analysis Pipeline

[![Tests](https://github.com/miksrv/observatory-pipeline/actions/workflows/tests.yml/badge.svg)](https://github.com/miksrv/observatory-pipeline/actions/workflows/tests.yml)

Automated Python service for processing astronomical FITS frames from an observatory telescope. Runs on a dedicated observatory server, performs quality control, plate solving, source extraction, catalog cross-matching, anomaly detection, and reports everything to a remote REST API.

---

## Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Modules](#modules)
- [Anomaly Detector Deep-Dive](docs/anomaly-detector.md)
- [Deployment with Docker](#deployment-with-docker)
  - [1. Install Docker](#1-install-docker)
  - [2. Prepare directories on the host](#2-prepare-directories-on-the-host)
  - [3. Download ASTAP star catalogs](#3-download-astap-star-catalogs)
  - [4. Configure environment variables](#4-configure-environment-variables)
  - [Configuration Reference](#configuration-reference)
  - [Remote Configuration via API](#remote-configuration-via-api)
  - [5. Build and start the container](#5-build-and-start-the-container)
  - [External volumes reference](#external-volumes-reference)
  - [What installs automatically](#what-installs-automatically)
  - [Updating the pipeline](#updating-the-pipeline)
- [Running Locally (without Docker)](#running-locally-without-docker)
- [File Organization](#file-organization)
- [Tests](#tests)
- [API Endpoints Used](#api-endpoints-used)
- [Dependencies](#dependencies)
- [Security](#security)
- [Task Tracking](#task-tracking)

---

## Overview

The pipeline monitors an incoming directory for new FITS files. Each file is processed through a sequence of steps: quality check → plate solving → image subtraction → catalog matching → photometry → registration with the API → archiving. A frame that fails QC is still registered (with its QC metrics and no sources) and archived, so the operator can see why it failed. Anomaly detection and finder charts are separate stages, run as their own tasks when the operator requests them.

```
New FITS file
     │
     ▼
fits_header.extract_headers()   ← parse metadata
     │
     ▼
qc.analyze()                    ← check quality
     ├─ not OK → register frame (QC metrics, no sources) → archive   STOP
     └─ OK ──────────────────────────────┐
                                         ▼
                              astrometry.solve()    ← plate solve + source list
                                         │
                                         ▼
                              subtraction.run()     ← diff vs archived frames (optional)
                                         │
                                         ▼
                         catalog_matcher.match()    ← Simbad + Gaia DR3 + 2MASS + Pan-STARRS + MPC
                                         │
                                         ▼
                              photometry.measure()  ← calibrated magnitudes (Gaia zero-point)
                                         │
                                         ▼
                         api_client.post_frame()    ← register frame, get frame_id
                                         │
                                         ▼
                         api_client.post_sources()  ← save all sources
                                         │
                                         ▼
                         FITS_ARCHIVE/{object}/{filter}/   ← archive frame


DETECT_ANOMALIES task (operator-triggered, per frame_id)
     anomaly_detector.detect() → api_client.post_anomalies()

GENERATE_CHARTS task (operator-triggered, per source_id)
     finder_chart.update_charts_for_sources() → POST /sources/{id}/chart
```

> **Note:** catalog matching and photometry run *before* the frame/sources are posted to the
> API — this lets matched Gaia DR3 stars serve as the photometric zero-point reference.
> Anomaly detection needs only what the API stores, so it can be re-run over an object's whole
> history without touching the FITS files; finder charts need the archived files.

---

## Architecture

This repository is one of two components:

| Component | Language | Role |
|---|---|---|
| **observatory-pipeline** (this repo) | Python 3.13 | Runs on the observatory server. Heavy astronomical computation, file management, API client. |
| **observatory-api** | PHP / CodeIgniter 4 | Runs on cloud hosting. REST API, MariaDB persistence, website backend. |

The pipeline communicates with the API exclusively over HTTPS using an API key. It has **no direct database access** — all persistence goes through API calls.

```
[Observatory Server]                     [Cloud Hosting]
┌─────────────────────────┐             ┌──────────────────────────┐
│  docker-compose         │             │  CodeIgniter 4 API       │
│  ┌───────────────────┐  │   HTTPS +   │  ┌────────────────────┐  │
│  │  pipeline (watch) │──┼──API Key───▶│  │  REST endpoints    │  │
│  │  worker   (tasks) │  │             │  └────────────────────┘  │
│  └───────────────────┘  │             │                          │
│                         │             │           │              │
│  Volumes (on host disk):│             │  ┌────────▼───────────┐  │
│  /data/fits/incoming    │             │  │  MariaDB           │  │
│  /data/fits/archive     │             │  └────────────────────┘  │
│  /data/fits/rejected    │             └──────────────────────────┘
│  /data/fits/raw         │
│  /data/astap/catalogs   │
└─────────────────────────┘
```

---

## Project Structure

```
observatory-pipeline/
├── CLAUDE.md                  ← design context (AI assistant and humans)
├── CHANGELOG.md               ← release notes; the top heading is the current version
├── ROADMAP.md                 ← proposed future capabilities
├── Dockerfile
├── docker-compose.yml         ← two services: pipeline (watcher) and worker
├── .env.example               ← environment variable template
├── requirements.txt
├── config.py                  ← loads all settings from .env (+ remote settings)
├── logging_setup.py           ← stderr + rotated per-service log files
├── version.py                 ← release from CHANGELOG.md, sent as X-Pipeline-Version
├── watcher.py                 ← monitors FITS_INCOMING, submits ANALYZE tasks
├── worker.py                  ← polls the API task queue, dispatches to pipeline.py
├── pipeline.py                ← the processing stages for one frame
│
├── docs/
│   ├── API.md                 ← REST API endpoint reference
│   ├── API-TASKS.md           ← work queued for observatory-api
│   ├── ISSUES.md              ← open questions and deferred follow-ups
│   ├── AUDIT-2026-08-18.md    ← rationale behind the audit finding IDs cited in code
│   ├── anomaly-detector.md    ← deep-dive into modules/anomaly_detector/
│   └── PLAN-*.md              ← plans of work in progress
│
├── modules/
│   ├── archive_layout.py      ← where a frame lives under FITS_ARCHIVE
│   ├── cfa.py                 ← reduce a colour (Bayer) mosaic to a mono 2×2-superpixel frame
│   ├── fits_header.py         ← extract FITS headers into structured dict
│   ├── normalizer.py          ← normalize object/filter/frame-type names and filenames
│   ├── qc.py                  ← quality control: bad frame detection
│   ├── astrometry/            ← plate solving (astap) + source extraction (sep)
│   ├── photometry.py          ← aperture photometry (photutils), Gaia zero point
│   ├── forced_photometry.py   ← photometry at catalog positions blind detection missed
│   ├── subtraction.py         ← image subtraction against archived frames (transients/movers)
│   ├── catalog_matcher/       ← cross-match: Simbad, Gaia DR3, 2MASS, Pan-STARRS DR1, MPC
│   ├── anomaly_detector/      ← comparison with history + anomaly classification
│   ├── ephemeris.py           ← JPL Horizons queries for solar system objects
│   ├── finder_chart/          ← per-source finder charts (track / stamp strip / before-after, GIFs)
│   └── catalog_preview.py     ← PREVIEW_CATALOG_MATCH diagnostic chart
│
├── api_client/                ← all HTTP calls to observatory-api, split by resource
├── tools/
│   └── migrate_archive_layout.py  ← one-off: flat archive → object/filter + _calibration
│
└── tests/                     ← one test file per module, plus conftest.py
```

> Every module in `modules/` has dedicated unit tests, including `subtraction.py`.

---

## Modules

### `watcher.py`
Entry point. Uses `watchdog` to monitor `FITS_INCOMING` for new `.fits` / `.fit` files. Does not call the pipeline itself — buffers arriving paths and, after a `WATCHER_DEBOUNCE_SEC` quiet period (or immediately if `WATCHER_MAX_BATCH_SIZE` is reached), submits everything buffered as one `ANALYZE` task to observatory-api's job queue. `worker.py` is what actually processes each item. See CLAUDE.md's `watcher.py` and "Job queue" sections for the full design.

### `pipeline.py`
Three independently callable stages, plus `run()` composing all three for one file (used by tests and ad hoc runs; the live path goes through the task queue): `analyze_frame()` (QC → astrometry → image subtraction → catalog matching → photometry → `post_frame`/`post_sources` → archive — catalog matching and photometry intentionally run *before* the frame is posted to the API, so matched Gaia DR3 stars can be used as the photometric zero-point reference), `detect_anomalies_for_frame_data()`/`detect_anomalies_for_frame_id()` (anomaly detection → `post_anomalies`), and `generate_charts_for_anomalies()`/`generate_charts_for_source_ids()` (finder charts). Each stage handles failures in the modules it calls gracefully — a crash in catalog matching does not abort the frame.

### `worker.py`
Entry point for the job-queue worker (separate `docker-compose.yml` service). Polls observatory-api's `GET /tasks?status=PENDING` and dispatches each task's items to the matching `pipeline.py` stage — see CLAUDE.md's "Job queue" section. Lets any of the three production stages be re-run independently (e.g. re-classifying an object's whole observation history under a fixed anomaly-detection bug, without re-running astrometry/photometry on every frame again). Also dispatches a fourth, non-production task type, `PREVIEW_CATALOG_MATCH` — a diagnostic tool (see `modules/catalog_preview.py` below) that renders a PNG per frame with detected sources circled green (catalog-matched) or red (unmatched) and uploads it to observatory-api, without ever registering a frame/source or touching the input file.

### `modules/catalog_preview.py`
Backs `PREVIEW_CATALOG_MATCH`. Runs `qc.analyze()` (never moving a rejected frame — this is a read-only diagnostic) → `astrometry.solve()` → `subtraction.run()` → `catalog_matcher.match()` on a frame, then renders every detected source as a circle on the frame's own pixel data straight into an in-memory PNG (no local file left behind — `pipeline.preview_catalog_match()` uploads the bytes via `POST /tasks/{task_id}/items/{item_id}/chart` and that's the only place the image ends up). Calls the real `catalog_matcher.match()`, so repeated frames of the same object/session in one task benefit from its on-disk cache exactly like a production `ANALYZE` run.

### `modules/fits_header.py`
Reads the FITS primary header using `astropy.io.fits`. Normalizes keyword aliases (e.g., `CCD-TEMP` vs `CCDTEMP`, `EXPTIME` vs `EXPOSURE`, and pixel-scale aliases `XPIXSZ`/`PIXSIZE`/`PIXSCALE1`/`PIXELSZ`/`PIXSCALE`). Returns a structured dict ready for the API payload.

### `modules/normalizer.py`
Normalizes FITS header values and filenames for consistency across different capture software: object names (`M 51` → `M51`, plus Caldwell/Sharpless/Abell/UGC/PGC/MCG/Mrk/Arp/VCC/ESO catalog prefixes), filter names (`Blue` → `B`, `Luminance` → `L`, `H-Alpha` → `Ha`, plus `G`, `NII`, and standard Johnson-Cousins/SDSS filters), and frame types (`Light Frame` → `Light`, `domeflat` → `Flat`, `science` → `Light`). Also generates the standardized filename when `NORMALIZE_ENABLED=true`: `{Object}_Light_{Filter}_{Exp}_{DateTime}.fits` for Lights, `{Camera}_{Type}[_{Filter}]_{Exp}_{DateTime}.fits` for calibration frames (filter on Flats only; a missing filter is written `NONE`).

### `modules/qc.py`
Computes quality metrics without plate solving:

| Metric | Description |
|---|---|
| **FWHM** | Median star sharpness in arcseconds — indicates focus quality |
| **Elongation** | Major/minor axis ratio — indicates tracking or trailing |
| **SNR** | Median signal-to-noise ratio of detected sources |
| **Sky background** | Median background level after sigma clipping |
| **Star count** | Minimum number of detectable stars |
| **Cosmic ray fraction** | Via `astroscrappy` |

Quality flags:

| Flag | Condition | Action |
|---|---|---|
| `OK` | All metrics pass | Continue processing |
| `BLUR` | FWHM > threshold | Register + archive, no source analysis |
| `TRAIL` | Elongation > threshold, or stars doubled by a mount jump | Register + archive, no source analysis |
| `HIGH_BACKGROUND` | Sky background > threshold | Register + archive, no source analysis |
| `LOW_STARS` | Star count < minimum | Register + archive, no source analysis |
| `BAD` | Multiple issues, or too few stars under a bright sky | Register + archive, no source analysis |

A QC-failed frame is registered with the API (with its QC metrics and flag, and an empty source
list) and archived like any other, so an operator can see why it was rejected and a later
re-analysis can find it again. Astrometry, photometry, catalog matching and anomaly detection
are skipped for it, and image subtraction never uses it as a reference. `/fits/rejected/` is only
used by direct callers of `qc.analyze()` with `move_on_reject=True` — and for files that are not
a single exposure at all (see below).

### One-shot-colour cameras and stacks
A frame from a colour camera without a filter wheel (a Bayer mosaic, `BAYERPAT` in the header) is
reduced to a mono frame by averaging each 2×2 pixel block before anything else looks at it
(`modules/cfa.py`) — the pipeline analyses and archives that mono version. The **untouched colour
original is copied to `/fits/raw/{object}/`** under its own filename and never modified again:
use those files for your own colour stacking. A frame with no filter recorded is filed under the
filter `OSC`.

A debayered colour cube (`NAXIS=3`) or a stack produced by the capture software (`STACKCNT` or
`NCOMBINE` above 1 — e.g. ZWO ASIAIR's live stacks) is not an exposure the pipeline can analyse:
it is moved to `/fits/rejected/{object}/UNSUPPORTED_{filename}` and not registered.

### `modules/astrometry/`
A package split one file per step of `solve()` (`_astap.py`, `_wcs.py`, `_frame_geometry.py`, `_extraction.py`, `_streak.py` — see CLAUDE.md for the exact map), with `solve()` itself in `__init__.py`. Calls the `astap` binary as a subprocess (via `xvfb-run`, since astap needs a display even headless) for plate solving, and reads the solution from astap's `.wcs` side file (astap never writes into the FITS file; the header WCS is only a fallback). Runs `sep` (SourceExtractor Python wrapper) for source detection. Converts pixel coordinates to (RA, Dec) using `astropy.wcs.WCS`.

Returns a dict with `ra_center`, `dec_center`, `fov_deg`, `naxis1`/`naxis2`, the `wcs` object itself, and two source lists: `sources` (strict star filter) and `sources_all` (a looser filter that also keeps bright/saturated and faint detections, used for catalog matching and WCS offset correction so moving/transient objects aren't lost). Every source also carries a `saturated` bool (peak ADU ≥ `SATURATION_ADU`) and a `near_edge` bool (pixel position within `EDGE_MARGIN_FRAC` of any frame edge — see the anomaly detector's `SPACE_DEBRIS` classification below).

### `modules/photometry.py`
Aperture photometry via `photutils`. Performs differential photometry against Gaia DR3 reference stars in the field (requires ≥3 Gaia matches for a zero-point) — this makes brightness measurements immune to atmospheric transparency variations. Adds `flux_aperture`, `mag_instrumental`, `mag_calibrated`, `mag_err`, `calibrated`, `zero_point` (and a few more) to each source. A source flagged `saturated=True` is never measured (its aperture flux is not physically meaningful) and is excluded from the Gaia zero-point reference set.

### `modules/subtraction.py`
Image subtraction (difference imaging) — a second detection path for transients and moving objects that catalog matching alone would miss. If ≥`SUBTRACTION_MIN_FRAMES` frames of the same object are already archived, aligns them with `astroalign`, builds a median reference image, subtracts it from the new frame, masks out the vicinity of any saturated pixel (`SATURATION_MASK_RADIUS_ARCSEC`, to suppress astroalign residual artifacts around bright stars), and runs `sep` on the (masked) difference image (threshold `SUBTRACTION_DETECT_SIGMA`). Candidates are merged into the source list, flagged `_from_subtraction=True` so `modules/anomaly_detector/` can treat them with different coverage rules. Skipped gracefully when too few reference frames exist yet — e.g. for a brand-new target.

### `modules/catalog_matcher/`
A package, one file per catalog (`_gaia.py`, `_simbad.py`, `_2mass.py`, `_panstarrs.py`, `_mpc.py`) plus shared `_cache.py`/`_wcs_offset.py` and the `_match.py` orchestrator — see CLAUDE.md for the exact split. `__init__.py` re-exports `match()`/`get_gaia_stars()`/`get_mpc_objects()`. Cross-matches the source list against external catalogs using `astropy.coordinates.SkyCoord.match_to_catalog_sky()` with cone radius `MATCH_CONE_ARCSEC` (`MOVING_CONE_ARCSEC` for MPC). Also computes a Gaia-based WCS offset correction applied in-place to every source's coordinates before the remaining catalogs are queried (and, in `pipeline.py`, to the solved WCS itself).

Catalogs, queried in order:
1. **Simbad** — named objects: variable stars, double stars, galaxies, nebulae — provides rich `object_type`
2. **Gaia DR3** — ~1.8 billion stars, precise positions and G-band magnitudes; drives the WCS offset correction
3. **2MASS** — fallback for red/cool stars faint or absent in Gaia; J-band magnitude
4. **Pan-STARRS DR1** — fallback for faint optical sources below Gaia's completeness limit (δ > −30° only); r-band magnitude
5. **MPC** — all known asteroids and comets with orbital elements, at the observation epoch

### `modules/forced_photometry.py`
**Forced photometry / reverse matching** (precovery) — the reverse of `modules/catalog_matcher/` above: for every Gaia DR3 star / MPC object in the frame's footprint with no corresponding entry in `sources`, measures the flux at its predicted pixel position anyway, instead of treating it as "not detected". Recovers objects too faint for blind detection's threshold, and bright catalog stars the blind extractor's own filters happened to miss. Reuses the Gaia/MPC field lists `modules/catalog_matcher/` already fetched (no new network calls) and photometry.py's aperture-photometry math against the frame's already-computed zero-point. A genuine non-detection is dropped, not reported as an "upper limit". Gated by `FORCED_PHOTOMETRY_ENABLED`.

### `modules/anomaly_detector/`
Core science logic. A package split by concern (`types.py`, `_classify.py`, `_prefetch.py`, etc. — see CLAUDE.md for the exact map), with `__init__.py` re-exporting `detect()`/`AnomalyType`. Queries the API in a single batched call per frame (`POST /sources/near/batch`, `POST /frames/covering/batch`) for historical observations near every source at once, then classifies:

`anomaly_type` is a fixed enum of 10 values — `AnomalyType(str, Enum)` in `modules/anomaly_detector/types.py`, mirrored by `AnomalyModel::ALLOWED_TYPES` and an `ENUM` column constraint on the `observatory-api` side:

| `anomaly_type` | When assigned | Alert? |
|---|---|---|
| `FIRST_OBSERVATION` | Sky area never observed before | No |
| `KNOWN_CATALOG_NEW` | Not in history, but found in a catalog (Simbad/Gaia/2MASS/Pan-STARRS) — was simply below the detection threshold before | No |
| `VARIABLE_STAR` | Has history and Δmag > `DELTA_MAG_ALERT`, with either Simbad classifying it as a known variable, or the change exceeding `VARIABILITY_SIGMA` × the source's own same-filter historical scatter over at least `VARIABILITY_MIN_EPOCHS` epochs | No (logged) |
| `BINARY_STAR` | Has history, Δmag > `DELTA_MAG_ALERT`, Simbad classifies it as a known binary | No (logged) |
| `ASTEROID` | Shifted source, matched in MPC/SkyBot as an asteroid | No (logged + ephemeris) |
| `COMET` | Shifted source, matched in MPC/SkyBot as a comet | No (logged + ephemeris) |
| `SUPERNOVA_CANDIDATE` | New point source with no history near a Simbad galaxy, or an already-known galaxy brightening beyond `DELTA_MAG_ALERT` | **YES** |
| `MOVING_UNKNOWN` | Shifted source, not in MPC, elongation at or below the trail threshold | **YES** |
| `SPACE_DEBRIS` | Shifted source, not in MPC, elongation above the trail threshold — `SPACE_DEBRIS_ELONGATION_MIN` (3.0), or `SPACE_DEBRIS_EDGE_ELONGATION_MIN` (6.0) near the frame edge (fast trail) | **YES** |
| `UNKNOWN` | New point source, not in any catalog, area covered — or detected via image subtraction regardless of coverage | **YES** |

`FAINT_UNCATALOGUED`, a proposed classification for faint uncatalogued sources, is not implemented yet (see [CLAUDE.md](CLAUDE.md) Known Issues).

> A full deep-dive into this module — the batch prefetch strategy, the exact classification priority order, and a flowchart diagram — lives in **[docs/anomaly-detector.md](docs/anomaly-detector.md)**.

### `modules/ephemeris.py`
Queries JPL Horizons via `astroquery.jplhorizons`. Given an MPC designation and observation time, returns predicted (RA, Dec, magnitude, distance in AU, angular velocity in arcsec/hour).

### `modules/finder_chart/`
For every anomaly with a resolved `source_id`, (re)generates and uploads a small PNG showing every
frame that source has ever been detected on, with its position circled on each — fully
regenerated from the source's complete track on every new epoch, never patched in place. Two
styles, chosen by `anomaly_type`: a **track** chart (`ASTEROID`/`COMET`/`MOVING_UNKNOWN`/
`SPACE_DEBRIS`) — one background frame with a numbered circle + motion line per epoch, via a
per-epoch `WCS.world_to_pixel()` transform (no pixel-level alignment needed); or a **stamp strip**
(everything else) — one small crop per epoch centred on that epoch's own detected position, each
circled and labelled with timestamp/magnitude, for a classic before/after "blink" comparison.
`update_charts_for_sources()` handles every source_id for one frame in a single call — one
`POST /sources/tracks/batch` to fetch all their tracks, then uploads each rendered chart
individually via `POST /sources/{id}/chart`. Gated by
`CHART_ENABLED`; best-effort — a missing local archive file, API error, or rendering failure for
one source_id is logged and only downgrades that source_id's own result, never affecting any
other source_id in the same call or frame processing overall.

### `api_client/`
All HTTP communication with the remote API. A package split by REST resource (`frames.py`, `sources.py`, `anomalies.py`, `tasks.py`, `settings.py`, plus an internal `_shared.py`) — see CLAUDE.md for the exact split — with `__init__.py` re-exporting every public function, so the rest of the codebase just does `import api_client; api_client.post_frame(...)`. Uses `httpx` with async support and `tenacity` for automatic retry on transient failures (up to 3 attempts total — 2 retries — with exponential backoff). Sends `X-API-Key` and `Content-Type: application/json` on every request. History and coverage go through the batched `get_sources_near_batch`/`get_frames_covering_batch` (`modules/anomaly_detector/`), tracks through `get_source_tracks_batch` (`modules/finder_chart/`). Chart uploads use the per-source `upload_source_chart` endpoint — one request per chart. Also provides `get_settings()` for fetching remote configuration from the API at startup (see [Remote Configuration](#remote-configuration-via-api) below).

---

## Deployment with Docker

The recommended way to run the pipeline in production. Docker handles all Python dependencies automatically — no manual `pip install` needed on the server.

### 1. Install Docker

**Ubuntu / Debian:**
```bash
curl -fsSL https://get.docker.com | sh
sudo usermod -aG docker $USER
newgrp docker
```

**Verify:**
```bash
docker --version
docker compose version
```

Minimum required versions: Docker 20.10+, Docker Compose 2.0+.

---

### 2. Prepare directories on the host

Every host-side path in `docker-compose.yml` hangs off one directory, `HOST_DATA_DIR`, with the
same layout underneath. Compose reads it from `.env`; when it is unset it defaults to
`~/Developer/data`, so macOS development works out of the box without `sudo`:

```bash
mkdir -p ~/Developer/data/fits/{incoming,archive,rejected,raw}
mkdir -p ~/Developer/data/astap/catalogs ~/Developer/data/cache/catalog ~/Developer/data/logs
```

On a **production Linux server** the convention used throughout the rest of this document is
`/data` — create the same layout there and set `HOST_DATA_DIR=/data` in `.env` (step 4):

```bash
sudo mkdir -p /data && sudo chown $USER:$USER /data
mkdir -p /data/fits/{incoming,archive,rejected,raw}
mkdir -p /data/astap/catalogs /data/cache/catalog /data/logs
```

> Any other location works the same way — point `HOST_DATA_DIR` at it. `docker-compose.yml`
> itself never needs editing, so `git pull` stays conflict-free on the server.

---

### 3. Download ASTAP star catalogs

The `astap` plate solver (included in the Docker image) requires a local star catalog. **Catalogs are NOT bundled in the image** — they must be downloaded once and stored in `/data/astap/catalogs` (or whichever host directory you mount to `/astap/catalogs` inside the container).

ASTAP catalogs are available at SourceForge: **https://sourceforge.net/projects/astap-program/files/star_databases/**

**Recommended catalog: D50** (~3.3 GB, 50 million stars, works for most telescope apertures)

```bash
# Download and extract directly into the catalog directory
cd /data/astap/catalogs

# D50 catalog (recommended — works for most setups)
wget -O d50.zip "https://sourceforge.net/projects/astap-program/files/star_databases/d50_star_database.zip/download"
unzip d50.zip
rm d50.zip
```

**Alternative catalogs:**

| Catalog | Size | Stars | Use case |
|---------|------|-------|----------|
| **D80** | ~8 GB | 80 million | Large aperture telescopes, faint stars |
| **D50** | ~3.3 GB | 50 million | Recommended for most setups |
| **D20** | ~1.3 GB | 20 million | Smaller telescopes, faster solving |
| **D05** | ~300 MB | 5 million | Wide field, very fast solving |
| **W08** | ~100 MB | Wide field | Ultra-wide field lenses |

```bash
# Example: Download D20 (smaller, faster)
wget -O d20.zip "https://sourceforge.net/projects/astap-program/files/star_databases/d20_star_database.zip/download"
unzip d20.zip
rm d20.zip
```

After extraction the directory should contain files with extensions `.1476`, `.290`, etc. The pipeline passes `/astap/catalogs` to `astap` via the `ASTAP_CATALOGS` environment variable.

> The catalog download is a one-time operation. The same catalog directory is reused across container rebuilds and restarts because it is mounted from the host.

---

### 4. Configure environment variables

Copy the template and fill in your values:

```bash
cd /path/to/observatory-pipeline
cp .env.example .env
nano .env
```

`.env` contents:

```env
# ── Required ──────────────────────────────────────────────────────────────────
API_BASE_URL=https://your-cloud-host.com/api/v1
API_KEY=your-secret-api-key-here   # this server's own key: `php spark pipeline:create <name>` on the API host

# ── Host data directory (docker compose only; unset = ~/Developer/data) ───────
HOST_DATA_DIR=/data

# ── File watcher: false on a Linux server, true on Docker Desktop for macOS ───
WATCHER_USE_POLLING_OBSERVER=false

# ── FITS directory paths (inside the container) ───────────────────────────────
# These match the right-hand side of the volume mounts in docker-compose.yml.
# Change only if you customise the container paths.
FITS_INCOMING=/fits/incoming
FITS_ARCHIVE=/fits/archive
FITS_REJECTED=/fits/rejected
FITS_RAW_ARCHIVE=/fits/raw

# ── ASTAP plate solver ────────────────────────────────────────────────────────
ASTAP_BINARY=/usr/local/bin/astap
ASTAP_CATALOGS=/astap/catalogs
ASTAP_FOV_HINT=0              # FOV hint in degrees (0 = auto-detect from FITS)

# ── Observatory site (used for JPL Horizons topocentric ephemerides) ──────────
SITE_LAT=55.7558
SITE_LON=37.6173
SITE_ELEV=150

# ── Quality control thresholds (tune for your telescope and local seeing) ─────
QC_FWHM_MAX_ARCSEC=8.0
QC_ELONGATION_MAX=2.0
QC_DOUBLED_STARS_MAX_SHARE=0.1
QC_SNR_MIN=5.0
QC_STARS_MIN=10
QC_STARS_MIN_NARROWBAND=5     # softer floor for Hα/[OIII]/[SII]/[NII] frames — see below
QC_SKY_BACKGROUND_MAX=50000.0

# ── Narrowband filters (modules/normalizer.py, modules/qc.py, modules/photometry.py) ──
NARROWBAND_FILTERS=Ha,OIII,SII,NII

# ── Streak masking (astrometry + qc + subtraction modules) ────────────────────
STREAK_DETECT_SIGMA=3.0
STREAK_ELONGATION_MIN=5.0
STREAK_MIN_LENGTH_ARCSEC=30.0
STREAK_MASK_DILATE_ARCSEC=3.0

# ── Saturation detection (astrometry + subtraction modules) ───────────────────
SATURATION_ADU=60000
SATURATION_MASK_RADIUS_ARCSEC=10.0

# ── Cross-matching ────────────────────────────────────────────────────────────
MATCH_CONE_ARCSEC=5.0
MOVING_CONE_ARCSEC=120.0       # code default; see note below
DELTA_MAG_ALERT=0.5
VARIABILITY_MIN_EPOCHS=3
VARIABILITY_SIGMA=3.0

# ── Image subtraction (modules/subtraction.py) ────────────────────────────────
SUBTRACTION_MIN_FRAMES=3
SUBTRACTION_DETECT_SIGMA=5.0

# ── Photometry — sensor gain (photometry + forced_photometry modules) ────────
PHOTOMETRY_GAIN_E_PER_ADU=      # blank = read EGAIN/GAIN from each frame's header

# ── Forced photometry / reverse matching (modules/forced_photometry.py) ───────
FORCED_PHOTOMETRY_ENABLED=true
FORCED_PHOTOMETRY_MAG_LIMIT=20.0
FORCED_PHOTOMETRY_MIN_SNR=3.0

# ── Finder charts (modules/finder_chart/) ─────────────────────────────────────
CHART_ENABLED=true
CHART_STAMP_SIZE_ARCSEC=60.0
CHART_MAX_EPOCHS=12

# ── Normalization ─────────────────────────────────────────────────────────────
NORMALIZE_ENABLED=true        # Normalize object/filter names and filenames

# ── Logging ────────────────────────────────────────────────────────────────────
LOG_LEVEL=INFO                 # DEBUG, INFO, WARNING, or ERROR
```

> `API_KEY` must never be committed to git. It is listed in `.gitignore`.
>
> **Several observatory servers, one API.** Run one pipeline per server (each with its own
> `FITS_*` directories) against the same API, each with its **own** `API_KEY` — issued on the API
> host with `php spark pipeline:create <name>` (also `pipeline:list`, `pipeline:rotate`,
> `pipeline:revoke`, `pipeline:rename`). The key is the pipeline's identity: the API records the
> frames a pipeline registers as its own and routes every task that needs those files
> (`ANALYZE`, `PREVIEW_CATALOG_MATCH`, `DELETE_FRAME`, `DETECT_ANOMALIES`, `GENERATE_CHARTS`) to
> that pipeline only; history, coverage and anomalies are shared. Rotating or renaming keeps a
> pipeline's frames; two servers must never share a key. Remote settings (`GET /settings`) are shared by
> all pipelines and override each server's `.env`; to tune a numeric threshold per site
> (e.g. `QC_SKY_BACKGROUND_MAX`, `QC_FWHM_MAX_ARCSEC`), leave it blank in the API's settings so the
> local value is kept. A finder chart is drawn by the pipeline holding the source's latest frame
> and includes only the epochs whose files that server has.
>
> `.env.example` is kept in sync with `config.py`'s real defaults: `MOVING_CONE_ARCSEC=120.0`
> (widened because fast movers like Vesta travel ~60"/hr and 30" was too tight to reliably catch
> cross-frame shifts), `SUBTRACTION_MIN_FRAMES=3`, `SUBTRACTION_DETECT_SIGMA=5.0`,
> `FORCED_PHOTOMETRY_ENABLED=true`, `FORCED_PHOTOMETRY_MAG_LIMIT=20.0`,
> `FORCED_PHOTOMETRY_MIN_SNR=3.0`, `CHART_ENABLED=true`, `CHART_STAMP_SIZE_ARCSEC=60.0`,
> `CHART_MAX_EPOCHS=12`.

#### Configuration Reference

All settings are loaded from environment variables via `config.py`. Here is the complete list:

| Variable | Default | Required | Description |
|----------|---------|----------|-------------|
| **API** |
| `API_BASE_URL` | — | Yes | Base URL of the observatory-api (e.g., `https://your-cloud-host.com/api/v1`) |
| `API_KEY` | — | Yes | Secret API key for authentication |
| `API_RECOVERY_MAX_ATTEMPTS` | `2` | No | How many times a frame whose `POST /sources` or `POST /anomalies` exhausted its retries may re-queue itself as a recovery task. A 4xx is never retried, so without a bound such a frame would re-queue forever; past it the exact item is logged at ERROR for manual submission. |
| `API_OUTAGE_RETRY_SEC` | `300` | No | While the API does not answer at all (the request and a `GET /settings` probe both fail), the worker keeps the work in hand and retries every this many seconds instead of moving on to the next frame; `0` = fail after the quick retries. The watcher never waits. |
| **FITS Directories** |
| `FITS_INCOMING` | `/fits/incoming` | No | Directory to watch for new FITS files |
| `FITS_ARCHIVE` | `/fits/archive` | No | Archive of every processed frame — layout in [File Organization](#file-organization) |
| `FITS_REJECTED` | `/fits/rejected` | No | Directory for frames that fail QC |
| `FITS_RAW_ARCHIVE` | `/fits/raw` | No | Untouched colour originals of one-shot-colour (Bayer) frames, which are analysed as mono copies |
| **ASTAP Plate Solver** |
| `ASTAP_BINARY` | `/usr/local/bin/astap` | No | Path to the astap executable |
| `ASTAP_CATALOGS` | `/astap/catalogs` | No | Path to ASTAP star catalog directory |
| `ASTAP_FOV_HINT` | `0` | No | Field-of-view hint in degrees for faster plate solving. Set to 0 for auto-detection from FITS headers. Providing your telescope's approximate FOV (e.g., `1.5`) significantly speeds up plate solving. |
| `ASTAP_TIMEOUT_SEC` | `60` | No | Wall-clock limit for one ordinary (narrow-search) astap invocation. The subprocess is killed and the solve reported as failed past this. |
| `ASTAP_RETRY_FULL_RESOLUTION` | `true` | No | When astap finds no solution, try the same narrow search once more without downsampling and with more stars (`-z 1 -s 1000`) before the wide search. Solves crowded fields (globular clusters) that astap's own downsampling merges; 2-4 s on a frame that failed. |
| `ASTAP_RETRY_WIDE_SEARCH` | `true` | No | Retry a failed narrow solve with a blind wide search instead of giving up. Costs a much longer solve on frames that were never going to solve, so turn it off if throughput matters more than recovering badly-pointed frames. |
| `ASTAP_WIDE_SEARCH_RADIUS_DEG` | `30` | No | Search radius in degrees for that wide retry. |
| `ASTAP_WIDE_SEARCH_TIMEOUT_SEC` | `240` | No | Wall-clock limit for the wide retry, separate from `ASTAP_TIMEOUT_SEC` because a blind search legitimately takes far longer. |
| **Astrometry — Solve Validation** |
| `ASTROMETRY_PIXEL_SCALE_MIN_ARCSEC` | `0.05` | No | Lower bound of the plate scale a solved WCS must imply to be accepted. The WCS is authoritative for every downstream position, and nothing further down has anything to compare it against, so an implausible solve (most likely a false star-pattern match from the wide retry) is rejected outright rather than becoming a systematic frame-wide position error. |
| `ASTROMETRY_PIXEL_SCALE_MAX_ARCSEC` | `60.0` | No | Upper bound of the same check. Widen both if your setup's real plate scale sits outside this range. |
| `ASTROMETRY_SIP_MAX_DISPLACEMENT_FRAC` | `0.03` | No | Largest distortion (SIP) shift a solve may claim, as a fraction of the frame diagonal. Above it the solve is repeated with other options, then rejected. Raise it for a very wide lens. |
| `ASTROMETRY_GAIA_CHECK_MIN_SHARE` | `0.97` | No | When fewer than this share of the frame's bright detections land on a Gaia star, astap solves the frame again with other options and the solve that fits Gaia best is used. 0 turns the check off. |
| `ASTROMETRY_GAIA_CHECK_MIN_GAIN` | `0.02` | No | How much better (in share) another solve must fit Gaia to replace the first one. |
| **Quality Control** |
| `QC_FWHM_MAX_ARCSEC` | `8.0` | No | Maximum acceptable median FWHM in arcseconds. Frames exceeding this are rejected as `BLUR`. |
| `QC_DOUBLED_STARS_MAX_SHARE` | `0.1` | No | Share of the brightest stars allowed to have a companion at one common offset. Above it the mount jumped during the exposure (every star twice) and the frame is flagged `TRAIL`. `0` disables. |
| `QC_ELONGATION_MAX` | `2.0` | No | Maximum acceptable PSF elongation ratio (major/minor axis). Values >2.0 indicate star trailing due to tracking issues. |
| `QC_SNR_MIN` | `5.0` | No | Minimum acceptable median SNR of detected sources. |
| `QC_STARS_MIN` | `10` | No | Minimum number of detected stars. Frames with fewer stars are rejected as `LOW_STARS`. |
| `QC_STARS_MIN_NARROWBAND` | `5` | No | Same as `QC_STARS_MIN`, but used instead of it when the frame's own filter is narrowband (see `NARROWBAND_FILTERS` below) — a narrowband frame of the same field genuinely detects far fewer stars than a broadband one. |
| `QC_SKY_BACKGROUND_MAX` | `50000.0` | No | Maximum acceptable median sky background in ADU. Frames exceeding this are rejected as `HIGH_BACKGROUND` (twilight, moonlight, cloud, stray light). Tune to your own site's typical dark-sky background. |
| **Narrowband Filters** |
| `NARROWBAND_FILTERS` | `Ha,OIII,SII,NII` | No | Comma-separated, normalized filter short codes too narrow to carry a representative star sample or a trustworthy Gaia DR3 zero-point. Frames shot in one of these use `QC_STARS_MIN_NARROWBAND` above, and `modules/photometry.py` never attempts magnitude calibration on them (see CLAUDE.md's "Filters — real astronomy context"). |
| **Star Detection Filtering** |
| `SEP_DETECT_THRESH` | `10.0` | No | Detection threshold in sigma above background for SEP source extraction. Higher = fewer, more reliable detections. |
| `SEP_MIN_AREA` | `15` | No | Minimum connected pixels for a valid source detection. Filters out hot pixels and noise. |
| `STAR_FWHM_MIN_PX` | `1.2` | No | Minimum FWHM in **pixels**. Sources below this are hot pixels or cosmic rays — a property of the pixel grid, so it holds for any optics (a lit 2×2 block measures 1.18 px). |
| `STAR_FWHM_MAX_ARCSEC` | `8.0` | No | Maximum FWHM in arcseconds. Sources above this are extended objects (nebulae, galaxies) or badly defocused. |
| `STAR_ELONGATION_MAX` | `1.5` | No | Maximum elongation for valid star detections. Filters out trails and extended objects. |
| `SOURCES_ALL_ELONGATION_MAX` | `15.0` | No | Maximum elongation for the loose `sources_all` list that catalog matching and anomaly detection operate on — far above `STAR_ELONGATION_MAX` on purpose, since a trailed detection is exactly what `modules/anomaly_detector/` needs in order to classify `SPACE_DEBRIS`. Must stay comfortably above `SPACE_DEBRIS_EDGE_ELONGATION_MIN`, or a trailed near-edge source is cut before the classifier can see it; `modules/astrometry/_extraction.py` logs a warning if it isn't. |
| `STAR_SNR_MIN` | `50.0` | No | Minimum SNR (peak/rms) for valid star detections. Higher = fewer but more reliable. |
| **Streak Masking** |
| `STREAK_DETECT_SIGMA` | `3.0` | No | Coarse, non-deblended pre-pass's own detection threshold (sigma above background) — finds satellite/aircraft trails and diffraction-spike arms before the real point-source/diff-image extraction runs, so they can't fragment into false stars (or, on the subtraction diff image, into many separate `SPACE_DEBRIS`-eligible candidates for one trail). Kept lower than `SEP_DETECT_THRESH`/`SUBTRACTION_DETECT_SIGMA` — a faint trail's brightness can otherwise dip below a higher threshold often enough to still fragment. |
| `STREAK_ELONGATION_MIN` | `5.0` | No | A coarse candidate is masked as a streak only when its elongation is at or above this AND its bounding-box diagonal is at or above `STREAK_MIN_LENGTH_ARCSEC` — an ordinary star, even a deblended close pair, never reaches both. |
| `STREAK_MIN_LENGTH_ARCSEC` | `30.0` | No | See `STREAK_ELONGATION_MIN` above. |
| `STREAK_MASK_DILATE_ARCSEC` | `3.0` | No | Small dilation applied to the coarse streak mask before use, so the segmentation boundary doesn't leave a thin rim of trail pixels detectable as their own tiny fragment. |
| **Saturation Detection** |
| `SATURATION_ADU` | `60000` | No | Sensor pixel value (ADU) at/above which a pixel is considered saturated. `modules/astrometry/_extraction.py` flags any source whose peak reaches this as `saturated`; `modules/subtraction.py` masks its vicinity out of difference-image detection. Tune per camera's full-well/bit depth. |
| `SATURATION_MASK_RADIUS_ARCSEC` | `10.0` | No | Radius in arcseconds around a saturated pixel that `modules/subtraction.py` excludes from diff-image source detection, to suppress astroalign residual artifacts near bright/saturated stars. |
| **Cross-Matching** |
| `MATCH_CONE_ARCSEC` | `5.0` | No | Cone search radius in arcseconds for point-source catalog matching (Simbad, Gaia, 2MASS, Pan-STARRS). |
| `MOVING_CONE_ARCSEC` | `120.0` | No | Wider cone radius in arcseconds for moving-object (MPC) detection. Widened from an earlier default of `30.0` because fast movers like Vesta travel ~60"/hr. `.env.example` is up to date with this value — see the note above. |
| `MOVING_RATE_ARCSEC_PER_MIN` | `30.0` | No | How fast a moving object is assumed to be able to travel when `modules/anomaly_detector/` looks for its *previous* position. The wide history cone is sized per candidate as this rate times the gap to the historical detection, with `MOVING_CONE_ARCSEC` as its floor — a constant radius cannot express "how far could it have gone since then". |
| `MOVING_EXTEND_MAX_GAP_MIN` | `30.0` | No | The extension above only applies to a historical detection no older than this many minutes. Beyond it the cone stays at `MOVING_CONE_ARCSEC`. |
| `MOVING_CONE_MAX_ARCSEC` | `600.0` | No | Hard ceiling on the extended cone. Both bounds exist because a cone's false-positive risk grows with its area; without them the extension degenerates into a permanently wide cone. |
| `DELTA_MAG_ALERT` | `0.5` | No | Magnitude delta threshold that triggers a variability alert. |
| `VARIABILITY_MIN_EPOCHS` | `3` | No | Minimum number of same-filter historical detections a source needs before `modules/anomaly_detector/` will judge a magnitude change against its own light curve. Below this, a change that no catalog explains is not reported. |
| `VARIABILITY_CONFIRM_EPOCHS` | `2` | No | How many consecutive same-filter epochs, the current one included, must show a magnitude change before `VARIABLE_STAR`, `BINARY_STAR` or a brightening `SUPERNOVA_CANDIDATE` is reported. A single deviant epoch is what a cosmic ray or hot pixel in the aperture produces. `1` disables. |
| `VARIABILITY_SIGMA` | `3.0` | No | How many times its own historical scatter a source's magnitude must depart from its same-filter baseline to be reported as a `VARIABLE_STAR` candidate without any catalog classifying it as one. Keeps intrinsically noisy sources quiet; `DELTA_MAG_ALERT` still applies as an absolute floor. |
| **Edge-of-Frame Geometry** |
| `EDGE_MARGIN_FRAC` | `0.05` | No | Fraction of NAXIS1/NAXIS2 treated as "near the edge" — coma and other off-axis aberrations stretch a star's PSF near the edges/corners of a wide-field frame, inflating its measured elongation. `modules/astrometry/_extraction.py`/`modules/subtraction.py` flag such sources `near_edge`; tune to your own optics. |
| `SPACE_DEBRIS_ELONGATION_MIN` | `3.0` | No | Elongation threshold for the "single-exposure trail" `SPACE_DEBRIS` shortcut in `modules/anomaly_detector/`, for a source not flagged `near_edge`. |
| `SPACE_DEBRIS_EDGE_ELONGATION_MIN` | `6.0` | No | Same shortcut's threshold for a source flagged `near_edge` — higher, since coma alone can already push an ordinary star's elongation past `SPACE_DEBRIS_ELONGATION_MIN` near the edge of a wide-field frame. |
| **Image Subtraction** |
| `SUBTRACTION_MIN_FRAMES` | `3` | No | Minimum number of archived reference frames of the same object required before `modules/subtraction.py` will attempt image subtraction. |
| `SUBTRACTION_DETECT_SIGMA` | `5.0` | No | Detection threshold on the difference image, in multiples of background RMS. |
| `SUBTRACTION_REF_MAX_FWHM_RATIO` | `1.5` | No | A reference frame is excluded when its stamped `QCFWHM` exceeds the new frame's own measured FWHM by more than this factor. QC-failed frames are archived rather than dropped, so the reference directory mixes them in with good ones, and differencing a sharp frame against a blurred reference leaves a ring residual at every star. |
| `SUBTRACTION_REF_MAX_SCALE_DIFF` | `0.05` | No | A reference frame is excluded when its archived plate solve differs from the new frame's scale by more than this fraction — no fallback. INDI writes the mount's name into `TELESCOP`, so the scale is what keeps two telescopes on one mount (same camera) apart; it also separates binning modes and a reducer. |
| `SUBTRACTION_EDGE_ELONGATION_MAX` | `1.3` | No | A difference-image candidate inside the `EDGE_MARGIN_FRAC` zone survives only if it is this round *and* at least `SUBTRACTION_EDGE_SNR_MIN` strong. Deliberately stricter than the whole-frame equivalents — coma residuals near the edge are elongated and usually weak, and that is where the false positives concentrate. |
| `SUBTRACTION_EDGE_SNR_MIN` | `10.0` | No | See `SUBTRACTION_EDGE_ELONGATION_MAX` above. |
| `SUBTRACTION_HOT_PIXEL_MIN_SPREAD` | `0.5` | No | A difference-image candidate is dropped when the pixels next to its brightest one hold less than this fraction of the light the frame's own PSF would put there: a cluster of hot pixels, which measures as wide as a star. `0` disables. |
| `SUBTRACTION_RESIDUAL_RADIUS_FWHM` | `2.5` | No | An uncatalogued subtraction candidate within this many of its own FWHM (never less than `MATCH_CONE_ARCSEC`; in FWHM so it holds across telescopes) of a catalogued star of about the same brightness is that star's residual (coma-shifted or imperfectly cancelled PSF), not a transient — suppressed instead of alerted `UNKNOWN`. A transient much fainter than a neighbour this close is suppressed too. `0` disables. |
| `SUBTRACTION_RESIDUAL_MAX_DMAG` | `1.0` | No | How close in magnitude that neighbour must be. |
| `SUBTRACTION_PREROTATE_MIN_DEG` | `2.0` | No | Coarse-rotate a reference frame toward the new frame's own orientation before handing it to `astroalign`, whenever their position angles differ by at least this much (e.g. after a meridian flip). Below it the interpolation isn't worth the cost. |
| `SUBTRACTION_NOISE_CORR_MAX` | `4.0` | No | Cap on the noise-correlation factor a candidate's SNR is divided by. Resampling spreads each input pixel's noise across several output ones, so an aperture holds fewer independent measurements than pixels; the factor is measured from the frame's own difference image, and `1.0` restores the uncorrected formula. |
| **Photometry — Sensor Gain** |
| `PHOTOMETRY_GAIN_E_PER_ADU` | _(blank)_ | No | Sensor gain in electrons per ADU, for the Poisson term of the aperture flux error (`modules/photometry.py`, `modules/forced_photometry.py`). Blank means "read it from each frame's own header", preferring `EGAIN` over `GAIN` — on most CMOS cameras `EGAIN` is the true conversion factor while `GAIN` holds the camera's gain *setting* in arbitrary vendor units. A header value outside the plausible e⁻/ADU range is rejected with a warning and `1.0` is used. Set explicitly when your capture software writes no usable `EGAIN`. |
| **Photometry — Calibration** |
| `PHOTOMETRY_MIN_SNR` | `3.0` | No | Below this significance a measurement keeps its aperture numbers but is left uncalibrated (`mag_calibrated` stays `None`), so no magnitude-change branch can fire on a source at the detection limit. Same line `FORCED_PHOTOMETRY_MIN_SNR` draws on the other detection path. |
| `PHOTOMETRY_SKY_SIGMA_CLIP` | `3.0` | No | Sigma clipping applied to each source's sky annulus before its median is taken — the ring routinely catches a neighbouring star, a cosmic ray, or a supernova candidate's own host galaxy. Non-positive restores the unclipped median. |
| `PHOTOMETRY_MAX_ZERO_POINT_ERR` | `0.1` | No | Largest acceptable zero-point uncertainty in mag (standard error of the median over the reference stars). A frame above it is left uncalibrated rather than calibrated badly, since every star in it would share the error. `0` disables. |
| `PHOTOMETRY_REF_MAX_RUWE` | `1.4` | No | Maximum Gaia RUWE for a zero-point reference star. Above it the astrometric solution fits badly — usually an unresolved binary or a blend whose aperture holds two stars' flux. Gaia-flagged variable and `duplicated_source` stars are screened out alongside this. |
| `PHOTOMETRY_COLOR_TERM_ENABLED` | `true` | No | Apply the configured colour term (`zp + k × (BP−RP − color_ref)`) instead of a single median offset. A star's instrumental magnitude differs from Gaia's broadband G by an amount depending on its own colour, so one constant leaves a colour-dependent bias. |
| `PHOTOMETRY_COLOR_TERMS` | *(empty)* | No | Fixed `k` per normalized filter, e.g. `B:-1.0,G:-0.45,L:-0.40,R:-0.08`. Only the zero point is fitted per frame, so every epoch is transformed identically — a per-frame fitted `k` flipped on and off between neighbouring frames and made every star "vary" between epochs. Calibrate from the `colour term measured on this frame` log lines. A filter with no entry gets no colour term. |
| `PHOTOMETRY_COLOR_TERM_MIN_REFS` | `10` | No | Minimum reference stars carrying a Gaia colour before the per-frame diagnostic fit is attempted. |
| `PHOTOMETRY_COLOR_TERM_MIN_SPAN` | `0.5` | No | Minimum BP−RP span those references must cover for the diagnostic fit. |
| `PHOTOMETRY_COLOR_TERM_MAX` | `1.5` | No | A diagnostic `k` beyond this magnitude-per-colour is treated as a degenerate fit and not logged. |
| **Forced Photometry / Reverse Matching** |
| `FORCED_PHOTOMETRY_ENABLED` | `true` | No | Enable/disable the forced-photometry pass (`modules/forced_photometry.py`) entirely. |
| `FORCED_PHOTOMETRY_MAG_LIMIT` | `20.0` | No | Faintest Gaia DR3 G-band magnitude eligible for forced photometry — tune to a couple of magnitudes above your own setup's typical detection limit. Not applied to MPC objects (already filtered by `MPC_MAG_LIMIT`). |
| `FORCED_PHOTOMETRY_MIN_SNR` | `3.0` | No | Minimum significance (net_flux / flux_err) for a forced measurement to be reported; below this it's a genuine non-detection and is dropped. |
| `FORCED_PHOTOMETRY_MAX_CATALOG_DEVIATION_MAG` | `1.5` | No | A forced recovery whose calibrated magnitude disagrees with the star's own Gaia G by more than this measured something other than that star (a galaxy's light, a neighbour's wing) and is dropped — on a test run most recoveries of G≈19–20 stars were off by >2 mag and fed false `VARIABLE_STAR` alerts. `0` disables. |
| `FORCED_PHOTOMETRY_BLEND_FWHM` | `2.0` | No | A forced position with another catalog entry closer than this many frame FWHM is skipped: two stars that close share most of their light, so the aperture measures the pair and reports it as one star's magnitude. `0` disables the check, as does an unknown frame FWHM. |
| **Finder Charts** |
| `CHART_ENABLED` | `true` | No | Enable/disable per-source finder-chart generation (`modules/finder_chart/`). |
| `CHART_STAMP_SIZE_ARCSEC` | `60.0` | No | Half-width of the per-epoch crop for the `stamp_strip` style (stationary anomalies), in arcseconds. |
| `CHART_MAX_EPOCHS` | `12` | No | Cap on the number of epochs drawn on one chart (oldest dropped first). |
| `CHART_GIF_ENABLED` | `true` | No | Also render an animated GIF companion (`track_gif` / `stamp_strip_gif`) beside the static chart. A bonus asset — a GIF failure never downgrades the static chart's own result. |
| `CHART_GIF_FRAME_DURATION_MS` | `700` | No | Milliseconds each GIF frame is shown. |
| `CHART_PREROTATE_MIN_DEG` | `2.0` | No | Rotate a non-reference epoch's crop toward the most recent epoch's orientation when the two differ by at least this much, so a "blink" comparator shows only astrophysical change and not a meridian flip. |
| **Watcher Batching** |
| `WATCHER_DEBOUNCE_SEC` | `5.0` | No | Quiet period after the most recently arrived FITS file before `watcher.py` submits everything buffered so far as one `ANALYZE` task. |
| `WATCHER_MAX_BATCH_SIZE` | `200` | No | Flush the pending batch immediately once it reaches this many files, instead of waiting out the full debounce window. |
| `WATCHER_USE_POLLING_OBSERVER` | `false` | No | Force watchdog's polling observer instead of the native filesystem events. Needed where native events don't reach the container — notably Docker Desktop bind mounts on macOS. |
| `WATCHER_POLLING_INTERVAL_SEC` | `2.0` | No | How often the polling observer rescans, when it is in use. |
| **Catalog Query Cache** |
| `CATALOG_CACHE_DIR` | `/cache/catalog` | No | On-disk directory for cached Gaia/Simbad/2MASS/Pan-STARRS/MPC query results. Mount from a host path OUTSIDE the container (see `docker-compose.yml`'s `worker` service) so it survives a container rebuild — important since this gets restarted often during testing. |
| `CACHE_TTL_HOURS` | `1.0` | No | How long a cached catalog query result stays valid, in hours. |
| `SKYBOT_MAX_ATTEMPTS` | `3` | No | Total attempts for one MPC/SkyBot cone search. IMCCE intermittently returns a malformed answer ("No table found") that succeeds on a retry; a query that fails every attempt goes to the next source in `MPC_SOURCES`. `1` disables retrying. |
| `SKYBOT_RETRY_DELAY_SEC` | `3.0` | No | Wait before the second SkyBot attempt, doubled after each further failure. |
| `MPC_SOURCES` | `skybot,jpl` | No | Sources of known asteroids and comets, in order of preference: `skybot` (IMCCE SkyBot) and `jpl` (JPL Small-Body Identification API). The first that answers decides the frame; the next is asked only when one fails, and a frame gets no MPC matching only when all fail. Both give the same designations. `jpl` uses the observer site `SITE_LAT`/`SITE_LON`/`SITE_ELEV`. |
| `MPC_SOURCE_COOLDOWN_SEC` | `900` | No | A source that failed is asked last for this many seconds, so frames stop spending a down service's retries first. `0` keeps the `MPC_SOURCES` order fixed. |
| `JPL_SBIDENT_TIMEOUT_SEC` | `120` | No | Timeout of one JPL Small-Body Identification request (~25 s is normal: it integrates every candidate orbit). |
| `JPL_SBIDENT_MAX_ATTEMPTS` | `2` | No | Total attempts for one JPL request on a transport error or 5xx (waits as `SKYBOT_RETRY_DELAY_SEC`). A 4xx is not retried. |
| `SIMBAD_SERVERS` | `simbad.cds.unistra.fr,simbad.harvard.edu` | No | Simbad servers in order of preference — the CDS original and its official Harvard mirror, the two astroquery knows. The first that answers decides the frame; the next is asked only when one fails. |
| `TWOMASS_SOURCES` | `vizier.cds.unistra.fr,vizier.idia.ac.za,gaia` | No | Sources of the 2MASS Point Source Catalog in order of preference: VizieR host names (CDS, a mirror) or `gaia`, the ESA Gaia archive's copy (`gaiadr1.tmass_original_valid`). Every source gives the same designations. |
| `PANSTARRS_SOURCES` | `vizier.cds.unistra.fr,gaia` | No | Sources of Pan-STARRS DR1: VizieR host names or `gaia`, the ESA Gaia archive's copy (`gaiadr2.panstarrs1_original_valid`, same `objID`). No VizieR mirror carries this table; the archive copy answers a sparse field in under a minute and gives up on a dense one (M33, NGC 6946). |
| `GAIA_SOURCES` | `esa,ari` | No | Sources of Gaia DR3 in order of preference: `esa`, the ESA Gaia archive, and `ari`, ARI Heidelberg's TAP copy of `gaiadr3.gaia_source` (same `source_id`). The first that answers decides the frame. Empty turns Gaia DR3 matching off. |
| `CATALOG_SOURCE_COOLDOWN_SEC` | `900` | No | A Simbad/Gaia DR3/2MASS/Pan-STARRS source that failed is asked last for this many seconds. `0` keeps the configured order fixed. |
| `SIMBAD_TIMEOUT_SEC` | `120` | No | Client-side timeout of one Simbad request (connect and read). astroquery's own limit is server-side and applies to asynchronous jobs only; without this a stalled host would hold the frame forever and the next server would never be asked. VizieR queries have astroquery's 60 s. |
| `SIMBAD_CONNECT_TIMEOUT_SEC` | `15` | No | The connect phase (TCP + TLS handshake) of that timeout, capped at `SIMBAD_TIMEOUT_SEC`. One query makes several requests, so a host stuck in the handshake used to cost each frame several full `SIMBAD_TIMEOUT_SEC` waits before the next server was asked. `0` = no separate connect limit. |
| `GAIA_MAX_STARS` | `200000` | No | Most Gaia DR3 stars kept per cone, brightest first (`ORDER BY phot_g_mean_mag`). A denser cone (M27 holds ~700 000 stars) is complete only down to the faintest G kept, uniformly over the field, and a warning logs that depth; detections reach G ~19-20. ~200 000 stars take ~2.5 min and ~20 MB per tile, cached once. Part of the Gaia cache key: changing it re-queries every tile. |
| `GAIA_ARCHIVE_TIMEOUT_SEC` | `300` | No | Socket timeout (per connect and per read) of every request to the ESA Gaia archive and ARI Heidelberg — the Gaia DR3 cone and the ESA copies of 2MASS and Pan-STARRS. A silent archive would otherwise hold a frame (and the worker's task) forever. A synchronous archive job answers only when finished — a 100-row cone took ~2 min on 2026-11-04, a 200 000-star Gaia cone ~2.5 min — so keep it generous: it is there to end a stall, not a slow answer. `0` = no timeout. |
| **Job Queue Worker** |
| `TASK_POLL_INTERVAL_SEC` | `10.0` | No | How often `worker.py` polls `GET /tasks?status=PENDING` when idle. |
| `TASK_POLL_BACKOFF_MAX_SEC` | `60.0` | No | Idle polling backs off exponentially up to this ceiling, resetting the moment a task is found. |
| `WORKER_MAX_RSS_MB` | `8192` | No | Above this resident memory the worker stops between two items (the task goes back to `PENDING`) and Docker's `restart: unless-stopped` starts it afresh. Even with freed memory returned after each item, it keeps about 20 MB per frame. `0` = never. |
| `CATALOG_HEALTH_INTERVAL_SEC` | `600` | No | How often the worker checks that each online catalog answers and reports it to the API dashboard (also once at start); `0` = off. |
| `CATALOG_OUTAGE_RETRY_SEC` | `300` | No | When a catalog of `CATALOG_OUTAGE_WAIT_FOR` does not answer during an ANALYZE item, the frame is not registered: the worker waits, re-checking the catalogs every this many seconds and showing the wait on the API dashboard, then analyses the frame again. `0` = no wait (the frame is registered DEGRADED). |
| `CATALOG_OUTAGE_WAIT_FOR` | `Simbad,Gaia DR3,2MASS,Pan-STARRS,MPC` | No | The catalogs worth waiting for (names as in `POST /frames` `processing.catalogs`; `MPC` = the `MPC_SOURCES`). |
| `CATALOG_OUTAGE_FRAME_RETRIES` | `2` | No | A catalog failing for one frame while its check says it answers (a dense field timing out on a slow mirror) is that frame's problem: it is tried this many more times, then registered DEGRADED. |
| `CATALOG_HEALTH_TIMEOUT_SEC` | `20` | No | Per-catalog timeout of that check. |
| **Observatory Site** |
| `SITE_LAT` | `0.0` | No | Observatory latitude in decimal degrees (positive = North). Used for topocentric ephemeris queries to JPL Horizons and the JPL Small-Body Identification fallback (`MPC_SOURCES`). |
| `SITE_LON` | `0.0` | No | Observatory longitude in decimal degrees (positive = East). |
| `SITE_ELEV` | `0` | No | Observatory elevation in metres above sea level. |
| `EPHEMERIS_TIMEOUT_SEC` | `30` | No | Budget for one JPL Horizons ephemeris lookup. Applied both as astroquery's own HTTP timeout (so an unresponsive Horizons ends the worker thread rather than leaving it parked on the shared executor) and as the outer wall-clock ceiling on the call. On timeout the anomaly is kept without its ephemeris rather than the frame stalling. |
| **Normalization** |
| `NORMALIZE_ENABLED` | `true` | No | Enable automatic normalization of FITS header values and filenames. Normalizes object names (`M 51` → `M51`), filter names (`Blue` → `B`, `Luminance` → `L`, `H-Alpha` → `Ha`), frame types (`Light Frame` → `Light`), and renames files to standard format `{Object}_{Type}_{Filter}_{Exp}_{DateTime}.fits`. Ensures consistency across different capture software. |
| **Logging** |
| `LOG_LEVEL` | `INFO` | No | Logging verbosity: `DEBUG`, `INFO`, `WARNING`, or `ERROR`. Applied by `logging_setup.configure_logging()` in both services; a remote value takes effect after the settings fetch at startup. |
| `LOG_DIR` | *(empty)* | No | Directory for persistent, size-rotated log files (`watcher.log`, `worker.log`), written alongside stderr. Empty = stderr only. `docker-compose.yml` sets it to `/logs` and mounts `HOST_DATA_DIR/logs` there. |
| `LOG_FILE_MAX_MB` | `20` | No | Size at which a log file is rotated. |
| `LOG_FILE_BACKUP_COUNT` | `10` | No | Rotated log files kept per service (`worker.log.1` … `.N`). |

#### Remote Configuration via API

In addition to `.env` / environment variables, most of the settings above can be overridden
centrally via the observatory-api's `settings` table — without redeploying `.env` files or
rebuilding Docker images on the observatory server.

**How it works:**

1. Both `watcher.py` and `worker.py` call `GET /settings` **once at startup** (before any
   processing begins).
2. The API returns a flat `{param_name: string_value}` map from its `settings` database table.
3. `config.apply_remote_settings()` casts each value to its correct Python type and overrides
   the corresponding module-level global in `config.py`.
4. If a parameter is **not present** in the API response, its local default (from `.env` or the
   hardcoded fallback in `config.py`) stays in effect.
5. If the API is **unreachable or returns an error**, all local defaults are used — the pipeline
   still starts normally.

**Security:** credentials (`API_KEY`), filesystem paths (`FITS_INCOMING`, `FITS_ARCHIVE`,
`FITS_REJECTED`, `FITS_RAW_ARCHIVE`, `ASTAP_BINARY`, `ASTAP_CATALOGS`, `CATALOG_CACHE_DIR`), and `API_BASE_URL`
cannot be overridden remotely — only the tunable thresholds, toggles, and site parameters
listed in [docs/API.md section 16](docs/API.md#16-pipeline-configuration-remote-settings) are
accepted.

**To change a setting remotely:** insert or update a row in the `settings` table on the API side
(e.g. `param = "QC_FWHM_MAX_ARCSEC"`, `value = "6.0"`), then restart the relevant container
(`docker compose restart pipeline worker`). The new value will be fetched on the next startup.

---

### 5. Build and start the container

```bash
# Build image and start in the background
docker compose up --build -d

# Follow live logs
docker compose logs -f

# Persistent log history (survives `down`, rebuilds and recreates)
tail -f "$HOST_DATA_DIR/logs/worker.log"

# Stop the pipeline
docker compose down
```

Stopping is graceful: the worker finishes the item it is processing (up to 5 minutes —
`stop_grace_period` in `docker-compose.yml`), puts any unstarted items of that task back on the
queue, and exits; the watcher submits the files it has buffered. A worker killed before that
(OOM, a second `Ctrl+C`) leaves its task `RUNNING` — reset it with
`PATCH /tasks/{id} {"status": "PENDING"}`; the item it was processing is then redone.

On the **first build**, Docker will:
1. Pull the `python:3.13-slim` base image
2. Install system packages (`libcfitsio-dev`, `file`, `libgtk-3-0`, `libharfbuzz-gobject0`, `libpango-1.0-0`, `libpangocairo-1.0-0`, `xvfb`)
3. Install the `astap` binary from the local archive under `install/` (it is **not** downloaded at build time — see [Development on Apple Silicon](#development-on-apple-silicon-m1m2m3-macs) below for how that archive gets there)
4. Install all Python dependencies from `requirements.txt`

Subsequent builds reuse cached layers and are much faster unless `requirements.txt` changes.

---

### Development on Apple Silicon (M1/M2/M3 Macs)

`install/` carries the `astap` archive for both architectures — `astap_amd64.tar.gz` (Linux
servers) and `astap_aarch64.tar.gz` (Apple Silicon, Raspberry Pi). The Dockerfile picks the one
matching the image's platform, so `docker compose up --build -d` builds natively on either
without any platform override. To refresh them, download the same file names from
https://sourceforge.net/projects/astap-program/files/linux_installer/.

On Docker Desktop for macOS also set `WATCHER_USE_POLLING_OBSERVER=true` in `.env` — host-side
file changes in a bind mount don't reliably reach the container as inotify events.

---

### External volumes reference

All persistent data lives **outside** the container on the host filesystem, under
`HOST_DATA_DIR` (see [step 2](#2-prepare-directories-on-the-host)). The mapping in
`docker-compose.yml`:

```yaml
    volumes:
      - ${HOST_DATA_DIR:-~/Developer/data}/fits/incoming:/fits/incoming
      - ${HOST_DATA_DIR:-~/Developer/data}/fits/archive:/fits/archive
      - ${HOST_DATA_DIR:-~/Developer/data}/fits/rejected:/fits/rejected
      - ${HOST_DATA_DIR:-~/Developer/data}/fits/raw:/fits/raw
      - ${HOST_DATA_DIR:-~/Developer/data}/astap/catalogs:/astap/catalogs
      - ${HOST_DATA_DIR:-~/Developer/data}/cache/catalog:/cache/catalog   # worker only
      - ${HOST_DATA_DIR:-~/Developer/data}/logs:/logs
```

| Host path, under `HOST_DATA_DIR` (macOS `~/Developer/data`, Linux `/data`) | Container path | Purpose |
|-----------|----------------|---------|
| `fits/incoming` | `/fits/incoming` | Drop new `.fits` / `.fit` files here. The watcher detects them automatically. |
| `fits/archive` | `/fits/archive` | Every processed frame (including QC failures): Lights under `{object}/{filter}/`, calibration under `_calibration/{night}/{type}/`. Suitable as the root of a read-only FTP share. |
| `fits/rejected` | `/fits/rejected` | Unsupported frames (colour cubes, stacks) are moved here with an `UNSUPPORTED_` prefix. |
| `fits/raw` | `/fits/raw` | Untouched colour originals of one-shot-colour frames, under their original filenames — for your own colour stacking. The pipeline itself works on mono copies. |
| `astap/catalogs` | `/astap/catalogs` | ASTAP star catalog files. Download once; survives container rebuilds. |
| `cache/catalog` | `/cache/catalog` | On-disk cache of external catalog queries (`CATALOG_CACHE_DIR`); survives rebuilds. |
| `logs` | `/logs` | `watcher.log` and `worker.log`, size-rotated (`LOG_DIR`, set by `docker-compose.yml`). Docker's own log is capped at 3 × 10 MB per service and is lost when a container is recreated; these files are the history. |

`extra_hosts: host.docker.internal:host-gateway` lets the container reach services running on the host machine.

---

### What installs automatically

When the Docker image is built, the following are installed **without any manual steps**:

| Component | How | Notes |
|-----------|-----|-------|
| Python 3.13 | Base image `python:3.13-slim` | |
| All Python packages | `pip install -r requirements.txt` | astropy, astroquery, photutils, sep, astroscrappy, astroalign, httpx, tenacity, watchdog, numpy, python-dotenv (plus `pytest`/`pytest-asyncio` for tests) |
| `libcfitsio` | `apt-get install libcfitsio-dev` | C library required by `astropy.io.fits` and `sep` |
| `xvfb` + GTK/Pango libs | `apt-get install xvfb libgtk-3-0 ...` | Virtual display required to run `astap` headless |
| `astap` binary | Extracted from `install/astap_amd64.tar.gz` or `install/astap_aarch64.tar.gz`, by platform | The plate solver executable, bundled in the repository as pre-downloaded archives |

**What is NOT automatic and requires manual action:**
- ASTAP star catalog files — must be downloaded once as described in [step 3](#3-download-astap-star-catalogs)
- The `.env` file — must be created from `.env.example`

---

### Updating the pipeline

```bash
git pull
docker compose up --build -d
```

Python packages are reinstalled only when `requirements.txt` changes. Catalog files are unaffected.

---

## Running Locally (without Docker)

For development and testing only.

```bash
git clone https://github.com/miksrv/observatory-pipeline.git
cd observatory-pipeline

python -m venv .venv
source .venv/bin/activate    # Windows: .venv\Scripts\activate

pip install -r requirements.txt

cp .env.example .env
# edit .env with your values

python watcher.py
```

You will also need `astap` installed locally and a catalog downloaded to the path specified in `ASTAP_CATALOGS`.

---

## File Organization

`FITS_ARCHIVE` is laid out for browsing — it is meant to be the root of a public, read-only FTP
share (the FTP server itself is a host service, not part of this repo). `modules/archive_layout.py`
owns the rules:

```
/fits/archive/
├── _calibration/
│   └── 2026-04-12/                 ← observing night: UTC date of obs_time − 12 h
│       ├── Bias/  ASI1600MM_Bias_0_2026-04-12T18-02-10.fits
│       ├── Dark/  ASI1600MM_Dark_300_2026-04-13T02-10-41.fits
│       └── Flat/  ASI1600MM_Flat_L_3_2026-04-12T18-30-05.fits
├── _UNKNOWN/                       ← Lights without OBJECT
│   └── L/
└── M51/
    ├── L/     M51_Light_L_300_2026-04-12T22-15-03.fits
    ├── Ha/
    └── NONE/  M51_Light_NONE_300_2026-04-12T22-15-03.fits   ← no filter recorded

/fits/rejected/                     ← not shared
└── M51/   UNSUPPORTED_frame.fits   ← colour cubes / capture-software stacks; DELETE_FRAME moves here

/fits/raw/                          ← not shared
└── M51/   colour originals of one-shot-colour frames
```

- The **frame type** decides calibration, whatever `OBJECT` says (capture software writes the
  current target into Darks and Flats). Calibration files are named after the camera
  (`INSTRUME`), not the object.
- There is no instrument level: `M51/L/` holds every L frame of M51 from any telescope. The
  instrument stays in the FITS header, and image subtraction only stacks references taken with
  the same `TELESCOP`/`INSTRUME`.
- Object names are sanitized: spaces become underscores, special characters are removed.
- The observatory-api database is the only index; it stores each frame's basename, and the
  pipeline finds the file by searching the archive.

**Migrating an archive from the old flat `{object}/` layout** — once, with both containers
stopped:

```bash
docker compose stop
docker compose run --rm --no-deps worker python tools/migrate_archive_layout.py --dry-run
docker compose run --rm --no-deps worker python tools/migrate_archive_layout.py
docker compose start
```

It moves Lights into their filter directory (names unchanged — the API stores them) and
calibration into `_calibration/` (renamed to the camera scheme), never overwrites, and leaves
astap side files and anything it cannot read where they are. A half-migrated archive still
works: lookups fall back to the flat layout.

---

## Tests

All external calls (API, astronomical catalogs, astap subprocess) are mocked. No network access or real FITS files are required.

```bash
# Run the full suite
pytest

# With verbose output
pytest -v

# With coverage report
pytest --cov=. --cov-report=term-missing

# Run a specific module
pytest tests/test_anomaly_detector.py
```

Every module under `modules/` has its own test file. CI (GitHub Actions) copies `.env.test` over
`.env` and runs `pytest tests/ -v --tb=short` — run the suite under both env files before pushing.
Coverage is not tracked in CI; use the `--cov` command above locally.

---

## API Endpoints Used

Full request/response documentation for every endpoint is in **[docs/API.md](docs/API.md)**.

| Method | Endpoint | Purpose | Docs |
|--------|----------|---------|------|
| `POST` | `/frames` | Register a new processed frame | [→ docs/API.md](docs/API.md#1-register-a-frame) |
| `POST` | `/frames/{id}/sources` | Save (replace) a frame's sources | [→ docs/API.md](docs/API.md#2-save-sources-for-a-frame) |
| `POST` | `/frames/{id}/anomalies` | Save (replace) a frame's anomalies | [→ docs/API.md](docs/API.md#3-save-anomalies-for-a-frame) |
| `POST` | `/sources/near/batch` | Historical sources near many positions, one call per frame (anomaly detection) | [→ docs/API.md](docs/API.md#6-get-historical-sources-near-multiple-positions-batch) |
| `POST` | `/frames/covering/batch` | Coverage check for many sky positions (anomaly detection) | [→ docs/API.md](docs/API.md#7-get-frames-covering-multiple-positions-batch) |
| `POST` | `/sources/tracks/batch` | Position tracks for many sources (finder charts) | [→ docs/API.md](docs/API.md#11-get-position-tracks-for-multiple-sources-batch) |
| `POST` | `/sources/{id}/chart` | Upload/replace a source's finder chart | [→ docs/API.md](docs/API.md#9-upload-a-sources-finder-chart) |
| `GET` | `/frames/nearest-before` | The nearest earlier frame of an object (before/after charts) | [→ docs/API.md](docs/API.md#12-get-the-nearest-earlier-frame-of-an-object) |
| `GET` | `/frames`, `/frames/{id}`, `/frames/{id}/sources` | Stored frames and their sources (standalone `DETECT_ANOMALIES`, `DELETE_FRAME`) | [→ docs/API.md](docs/API.md#13-list--get-frames) |
| | `/tasks…` | Task queue: list, claim, progress, preview chart upload | [→ docs/API.md](docs/API.md#14-task-queue) |
| `GET` | `/settings` | Remote pipeline configuration, read once at startup by `watcher.py` and `worker.py` | [→ docs/API.md](docs/API.md#16-pipeline-configuration-remote-settings) |

**Authentication:** every request sends `X-API-Key: <value>` and `Content-Type: application/json`. The key is read from `API_KEY` in `.env`.

**Retry policy:** HTTP 5xx and transport errors are retried (3 attempts total, ~2s between
each) via `tenacity`; HTTP 4xx errors are logged immediately and not retried. Exact parameters
and the reasoning behind the ~2s spacing are in [docs/API.md](docs/API.md#error-responses).

---

## Dependencies

| Package | Version | Purpose |
|---|---|---|
| `astropy` | >=6.0 | FITS I/O, WCS, coordinate transforms |
| `astroquery` | >=0.4.7 | Gaia, Simbad, MPC, JPL Horizons queries |
| `photutils` | >=1.12 | Aperture photometry |
| `sep` | >=1.4 | Fast source extraction (SourceExtractor wrapper) |
| `astroscrappy` | >=1.1 | Cosmic ray detection and removal |
| `astroalign` | >=2.4 | Frame alignment for `modules/subtraction.py` (image subtraction) |
| `matplotlib` | >=3.8 | PNG rendering for `modules/finder_chart/` (finder/discovery charts) |
| `numpy` | >=1.26 | Numerical operations |
| `scipy` | >=1.11 | Binary dilation of the saturation mask in `modules/subtraction.py` |
| `httpx` | >=0.27 | Async HTTP client for API calls |
| `tenacity` | >=8.2 | Retry logic with exponential backoff |
| `watchdog` | >=4.0 | Filesystem monitoring |
| `python-dotenv` | >=1.0 | `.env` file loading |
| `pytest` | >=8.0 | Test runner (dev/test dependency, in the main `requirements.txt`) |
| `pytest-asyncio` | >=0.23 | Async test support (dev/test dependency) |

---

## Security

- The API key is loaded from `.env` and sent as an `X-API-Key` header on every request
- The observatory server's outbound IP should be whitelisted on the cloud firewall
- Never commit `.env` to git — it is listed in `.gitignore`
- The pipeline has no inbound network exposure — it only makes outbound HTTPS calls

---

## Task Tracking

Open questions and deferred follow-ups: [docs/ISSUES.md](docs/ISSUES.md); work queued for
observatory-api: [docs/API-TASKS.md](docs/API-TASKS.md); proposed capabilities:
[ROADMAP.md](ROADMAP.md).

---

## License

See [LICENSE](LICENSE).
