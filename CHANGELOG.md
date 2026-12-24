# Changelog

## 1.9.3

### Patch Changes

- QC: a frame whose stars are all doubled by a mount jump during the exposure is flagged `TRAIL` (`QC_DOUBLED_STARS_MAX_SHARE`). Each half is round and sharp, so such frames used to pass as `OK`
- Subtraction: clusters of hot pixels are no longer reported as new sources (`SUBTRACTION_HOT_PIXEL_MIN_SPREAD`)
- Subtraction: a candidate's FWHM is stored in arcsec like every other source's. It was in pixels, so its photometry aperture and the detector's residual and diffuse-candidate checks used a wrong size
- Anomaly detection: an uncatalogued detection far wider than a star (a nebula knot) raises an alert only when the frames around it confirm it, as subtraction candidates already did

## 1.9.2

### Patch Changes

- Astrometry: every solve is checked against Gaia. When too few detections land on a Gaia star (`ASTROMETRY_GAIA_CHECK_MIN_SHARE`), astap solves the frame again with other options and the best fit is used (at least `ASTROMETRY_GAIA_CHECK_MIN_GAIN` better). Wrong or missing distortion terms left stars up to 230" off and gave thousands of false uncatalogued sources per frame (NGC6992, NGC6888, one M33 frame). Re-ANALYZE such frames
- Astrometry: a solve whose distortion terms move pixels by more than `ASTROMETRY_SIP_MAX_DISPLACEMENT_FRAC` (3%) of the frame diagonal is repeated with other options, and rejected if none helps
- Processing report: new issue code `solve_check_error`, Gaia did not answer while the solve was being checked (the frame is `DEGRADED`)

## 1.9.1

### Patch Changes

- Filters: a bare `H` (a filter-wheel slot name) is read as `Ha`, so such frames are narrowband (no calibration, Ha history and references) and archived under `Ha`. Frames already registered as `H` keep that name: delete them (DELETE_FRAME) and ingest them again to rename them

## 1.9.0

### Minor Changes

- Sources: forced photometry rows are sent with `forced: true` and read back on a standalone DETECT_ANOMALIES run, so the API can tell them from detections (requires observatory-api 1.9.0; an older API ignores the field)
- API client: `get_sources_near()`, `get_frames_covering()` and `get_source_track()` are removed with their endpoints (observatory-api 1.9.0); nothing called them, the batch versions stay

## 1.8.2

### Patch Changes

- Forced photometry: Gaia positions are no longer forced on a frame without a zero point (narrowband or 8-bit frame, failed calibration). Such a measurement had no magnitude and only made rows: an Ha frame of NGC6992 posted 18 000 sources, 15 919 of them forced Gaia stars without `mag`. MPC objects are still forced. Re-ANALYZE narrowband frames to drop the rows they already have

## 1.8.1

### Patch Changes

- ANALYZE: pairing an uncatalogued detection with its own subtraction candidate uses a k-d tree instead of comparing every pair: an Ha nebula frame with ~2700 uncatalogued detections spent 16 min in this step, now well under a second. The result is the same
- Forced photometry: the blend check finds a target's neighbours with a k-d tree instead of measuring the distance to every catalog star in the field, as its docstring already claimed. With up to 200 000 Gaia stars per field since 1.8.0 that scan took tens of minutes on a Milky Way frame. The result is the same

## 1.8.0

### Minor Changes

- Catalog matching: Gaia DR3 is no longer cut to the 50 000 stars nearest the tile centre. In dense Milky Way fields the frame corners had no Gaia at all: 95 of 206 cached tiles on lookatstars were cut, reaching a median 56 % of the needed radius, and about 3500 frames were analysed with them. Both Gaia sources (ESA, ARI Heidelberg) are now asked over TAP for the brightest stars first, up to the new `GAIA_MAX_STARS` (200000; a dense tile takes about 2.5 min once, then comes from the cache); an answer at the cap is complete to the G magnitude it logs, evenly over the field. The ESA copies of 2MASS and Pan-STARRS use the same query and fail over to the next source when a cone is too dense, instead of returning an arbitrary 50 000 rows. The astroquery Gaia client is no longer used. The Gaia cache key changed: delete the old `v2_gaia_*.json` files in `CATALOG_CACHE_DIR` and re-ANALYZE the affected frames
- Astrometry: when astap finds no solution, it is tried once more at full resolution with more stars (`-z 1 -s 1000`) before the wide search. astap's own downsampling merges the stars of a crowded field; this solved 23 of the 53 frames left unsolved on lookatstars (M3, NGC281 OIII, a few ASI585MC frames), 2-4 s each. New setting `ASTAP_RETRY_FULL_RESOLUTION` (on by default)
- Dependencies: minimum versions raised to the ones tested (astropy 8.0.3, astroquery 0.4.12, photutils 3.0, numpy 2.4, Pillow 13, httpx 0.29, watchdog 7.1, …). Rebuild the image on deploy: `docker compose build && docker compose up -d`
- Docker: the image moves from Python 3.11 to 3.13 (`python:3.13-slim`); same rebuild

### Patch Changes

- ANALYZE: an item whose file no longer exists fails at once, before anything is registered. It used to POST a frame without `obs_time`, which the API refused with a 400
- Tests: the catalog matcher tests use their own disk cache directory (in the Docker image one test read the previous one's cached answer)

## 1.7.4

### Patch Changes

- Gaia DR3: a second source, ARI Heidelberg's copy of `gaiadr3.gaia_source` (same `source_id`), asked when the ESA archive fails; `GAIA_SOURCES` (`esa,ari`) sets the order. The ESA archive is offline for the DR4 release until 2026-12-02, and about 2400 frames went DEGRADED without Gaia
- Catalog status: an HTML page counts as down whatever its HTTP status, and so does a VOSI `<available>false</available>`. The ESA archive answered with a 200 maintenance page, so Gaia counted as up, and each frame was analysed three times and registered DEGRADED instead of waiting. With CDS down too, Pan-STARRS now also shows as down (its archive copy is on ESA), so the worker waits for it while it is in `CATALOG_OUTAGE_WAIT_FOR`

## 1.7.3

### Patch Changes

- Astrometry: a frame whose name has a dot of its own (`..._0.250_secs_...`, ASIAIR's `..._60.0s_...`) and whose header already carries a WCS now gets astap's solve. astap wrote the `.wcs` under a truncated name, so the frame kept its unverified header WCS and left `.ini`/`.wcs` files behind in incoming. Re-ANALYZE such frames (45 Canis_Minoris frames on lookatstars)

## 1.7.2

### Patch Changes

- Catalog status: a `404` from a catalog's endpoint now counts as down. CDS answers 404 to Simbad TAP, so Simbad counted as up while it failed every frame, and each frame was analysed three times (about 13 min instead of 4) before going DEGRADED anyway
- Simbad: a host that cannot complete the connection gives up after `SIMBAD_CONNECT_TIMEOUT_SEC` (15 s) instead of `SIMBAD_TIMEOUT_SEC` per request. A Harvard mirror stuck in the TLS handshake cost every frame 4 minutes
- Worker: memory freed by an item is returned to the OS before the next one starts, and expired catalog answers are dropped from the in-process cache. The worker grew to 28 GB (swap full) in 4.5 days
- Worker: above `WORKER_MAX_RSS_MB` (8192) it stops between two items, its task goes back to `PENDING`, and Docker restarts it. About 20 MB per frame stays behind even after that, and only a restart gives it back

## 1.7.1

### Patch Changes

- Worker: while the API does not answer at all, the frame or report in hand is retried every `API_OUTAGE_RETRY_SEC` (300 s) until it does, instead of moving on — on 2026-11-05 an outage reported frames the API never took as done and left them in incoming. A failed `POST /frames` now fails its item instead of reporting it `DONE`
- Worker: when Simbad, Gaia DR3, 2MASS, Pan-STARRS or MPC (`CATALOG_OUTAGE_WAIT_FOR`) does not answer, an ANALYZE item registers nothing and waits, re-checking every `CATALOG_OUTAGE_RETRY_SEC` (300 s), then analyses the frame again — 209 frames went DEGRADED during the Gaia outage of 2026-11-15. The wait is reported in `POST /pipelines/catalogs` `waiting` (shown by observatory-api 1.6.1; an older one ignores it). A catalog failing for one frame while it answers otherwise is retried `CATALOG_OUTAGE_FRAME_RETRIES` (2) times, then the frame goes DEGRADED as before. The wait holds the whole worker (no other task runs meanwhile)
- Worker: at start, tasks targeted at this pipeline and still `RUNNING` from a previous run (stopped while the API was down, OOM, SIGKILL) go back to `PENDING` — they used to need a manual reset

## 1.7.0

### Minor Changes

- Analysis: `POST /frames` carries `processing` — `OK` / `DEGRADED` / `FAILED` / `SKIPPED`, the issues and each catalog's outcome — so a frame analysed incompletely (a catalog that did not answer, no plate solve, a step that raised) can be found and re-analysed; on 2026-11-07 seven frames went uncalibrated during a Gaia 503 unnoticed. Re-run `ANALYZE` to fill it in for older frames (requires observatory-api 1.6.0; an older API ignores it)
- Catalog matching: a frame without `DATE-OBS` is a failed MPC query on every run — SkyBot was asked for the epoch "None"

## 1.6.6

### Patch Changes

- Astrometry: astap solves a copy of the frame with every WCS card removed from its header (RA/DEC and FOCALLEN/XPIXSZ are kept, or derived from that WCS when the header has none). Re-solving an archived frame seeded astap with its own earlier SIP solve, and on 31 of the M33 2020 L/R frames it came back with a distortion fit 1000× too large — pixels up to 228″ off, ~800 unmatched sources per frame, ~2060 false `MOVING_UNKNOWN` alerts. Re-run `ANALYZE` on frames re-analyzed with 1.6.x (their archived headers carry the bad solve), then `DETECT_ANOMALIES`
- Catalog matching: the Gaia WCS-offset correction is applied only when it improves the match (neither the median separation nor the count within `MATCH_CONE_ARCSEC` gets worse, and one of them improves); on those frames a 33–59″ "offset" was applied although it made the match worse, and the check only logged it
- Worker: a `DETECT_ANOMALIES` item whose frame record could not be fetched (an API error, not a 404) re-queues detection instead of finishing as "not found", and an item whose detection was cut short by an API outage is reported `FAILED` — not `DONE` — when the recovery task cannot be queued either

## 1.6.5

### Patch Changes

- Archive: an archived frame is made readable by everyone (`a+r`). A move keeps the permissions the file arrived in incoming with, and 66 M51 frames copied in as `0600` sat in the archive invisible to the SFTP user browsing it
- Catalog matching: every request to the ESA Gaia archive (the Gaia DR3 cone and the archive copies of 2MASS and Pan-STARRS) has a socket timeout, `GAIA_ARCHIVE_TIMEOUT_SEC` (300 s). astroquery sets none, and a Pan-STARRS cone over M33 held the worker on a silent connection for 30 h, with the rest of its task and the next one waiting behind it; a silent connection is now a failed source and the frame goes on (the status request astroquery makes on import is bounded too, so a silent archive cannot hang the worker's start)
- Docker: both services run under an init process (`init: true`; recreate with `docker compose up -d`) — every astap solve left an `Xvfb` zombie behind, since Python as PID 1 never reaped it

## 1.6.4

### Patch Changes

- Catalog matching: Simbad, 2MASS and Pan-STARRS each come from a list of sources in order of preference, the next asked only when one fails (`SIMBAD_SERVERS`: CDS, then its Harvard mirror; `TWOMASS_SOURCES`: CDS VizieR, the IDIA mirror, then the ESA Gaia archive's copy; `PANSTARRS_SOURCES`: CDS VizieR, then the Gaia archive's copy — no VizieR mirror carries Pan-STARRS, and the archive copy answers sparse fields only). A failed source is asked last for `CATALOG_SOURCE_COOLDOWN_SEC` (900 s); a Simbad request has a client-side timeout, `SIMBAD_TIMEOUT_SEC` (120 s), so a stalled host cannot hold a frame forever. CDS Strasbourg has been unreachable since 2026-10-28 and the whole 590-frame ingest of that night was matched against Gaia alone; re-run `ANALYZE` on those frames
- Catalog matching: a 2MASS answer without a designation column gets designations in the catalog's own `hhmmssss±ddmmsss` form, not `Jhhmmss.s±ddmmss` — the same star must keep one `catalog_id` whichever source named it
- Worker: the catalog check probes every configured source of Simbad, 2MASS and Pan-STARRS; a catalog counts as up while any source answers, and the log says which mirror is serving it

## 1.6.3

### Patch Changes

- Analysis: a Light frame with no `OBJECT` card (or the placeholder `Unknown`) takes its object from the file name again, written back into the header — the "missing" marker was lost in normalisation, so all 59 M33 frames of 2023 were archived under `UNKNOWN/`; the file name `M_33_Light_…` now gives `M33`, not `M`. Re-run `ANALYZE` on frames archived under `UNKNOWN/`
- Worker: checks every online catalog it uses (Simbad, Gaia DR3, 2MASS and Pan-STARRS on VizieR, SkyBot / JPL SB Ident per `MPC_SOURCES`, JPL Horizons) at start and every `CATALOG_HEALTH_INTERVAL_SEC` (600 s, 0 = off; `CATALOG_HEALTH_TIMEOUT_SEC` 20 s) and reports it to the API dashboard — CDS was unreachable for the whole 2026-10-28 ingest and only the log said so (requires observatory-api 1.4.1; an older API's 404 is only logged)
- Filters: the filter-wheel slot names `O` and `S` are `OIII` and `SII` (narrowband) — 19 M33 frames were treated as broadband and calibrated against Gaia

## 1.6.2

### Patch Changes

- Ephemeris: JPL Horizons is asked for a small body (a comet by designation, at its closest apparition) — a bare name like `Artemis` also matched the Artemis missions and Horizons refused it as ambiguous, so 28 Artemis `ASTEROID`s of the 2026-10-28 run got no ephemeris; periodic comets (`29P`) failed the same way
- Anomalies: an uncatalogued detection within `SATURATED_HALO_RADIUS_FWHM` (2.0) × the FWHM of a saturated source in the same frame is a fragment of its halo or spikes, not an object — 43 `MOVING_UNKNOWN`s on the M45 frames lay 23–48″ from the Pleiades, 3 more beside Vesta (V=6)
- Analysis, anomalies: a moving object's own subtraction candidate (within `MATCH_CONE_ARCSEC` of its MPC match) is no longer kept as a second, uncatalogued source — C/2020 R4 got a `MOVING_UNKNOWN` beside its `COMET` in 55 frames; the detector drops such candidates already stored, so re-running `DETECT_ANOMALIES` is enough
- Anomalies: a subtraction candidate counts as a star's residual within `SUBTRACTION_RESIDUAL_RADIUS_FWHM` × the wider of its own and the star's FWHM (a point-like star's, when the frame's PSF is known) — one smeared Haumea frame, stars 6.6″ wide, posted 47 alerts for sharp residuals 6.8″ from them
- Anomalies: an extended galaxy's own detection (FWHM over `VARIABILITY_MAX_FWHM_RATIO` × the frame's PSF) brightening is no longer a `SUPERNOVA_CANDIDATE` — its aperture follows the seeing; M74's nucleus read 0.6–1.0 mag "brighter" twice

## 1.6.1

### Patch Changes

- Catalog matching: known asteroids and comets come from JPL's Small-Body Identification API when IMCCE SkyBot fails (`MPC_SOURCES`, default `skybot,jpl`) — SkyBot has answered 502 since 2026-10-23 and every frame ingested meanwhile got no `ASTEROID`/`COMET` matching; JPL names are written as SkyBot writes them (`Vesta`, `1998 SH133`, `C/2020 R4`, `29P`), so history does not split by source. A failed source is asked last for `MPC_SOURCE_COOLDOWN_SEC` (900 s). Set `SITE_LAT`/`SITE_LON`/`SITE_ELEV` — JPL computes positions for the observer's site; re-run `ANALYZE` on frames ingested during the outage

## 1.6.0

### Minor Changes

- Anomalies: a subtraction candidate wider than `SUBTRACTION_DIFFUSE_FWHM_RATIO` (2.5) × the frame's PSF stands as an alert only when the frames around it confirm it — 60 alerts on the M51/M63/M82 run were such blobs over pure noise; a new comet is still there in the next frames, a known one is matched through MPC
- Anomalies: a subtraction candidate beside a catalogued star counts as that star's residual when it is up to `SUBTRACTION_RESIDUAL_MAX_FAINTER_DMAG` (2.0) mag fainter than the star — it used to need the same brightness within 1 mag either way; a residual is part of the star's light, and on the M51 2025 frames 65 alerts were candidates 5–7″ from a star and 1–1.9 mag fainter. The bound on the brighter side is unchanged, so a transient outshining its neighbour is never suppressed
- Anomalies: a frame with `SUSPECT_FRAME_MIN_SOURCES` (3) or more uncatalogued star-like sources brighter than `SUSPECT_FRAME_MAG` (15) — ghost copies of real stars after a mount jump or a double exposure; 3 of the 522 frames on the M51/M63/M82 run, one of them posting 32 alerts — is logged as suspect, and keeps only the alerts the frames around it confirm
- Anomalies: an `UNKNOWN` must still be there in a later frame of the same field within `ALERT_CONFIRM_WINDOW_MIN` — withdrawn when every later same-filter frame that covers its position shows nothing there (a cosmic ray, a dithered hot pixel or a one-frame subtraction residual), reclassified `MOVING_UNKNOWN` when it lies on a track through the later frames (a mover first seen in this frame), kept when no later frame exists yet
- Anomalies: a `MOVING_UNKNOWN` is checked against the field's frames within `ALERT_CONFIRM_WINDOW_MIN` (180 min, before and after): kept when a third detection lies on its straight track or no frame can test it, withdrawn when it moves exactly as the telescope pointing (a hot pixel in a dithered sequence) or every same-filter frame that should show it does not — most of the 120 `MOVING_UNKNOWN`s on the M51/M63/M82 run were hot pixels and cosmic rays paired with each other; run `DETECT_ANOMALIES` after a night's frames are all ingested to get the check
- Anomalies: a light-curve `VARIABLE_STAR` (no catalog says the source varies) needs a well-measured point source — not a Simbad cluster or nebula (`Cl*`, `MoC`, `HII`, …), FWHM at most `VARIABILITY_MAX_FWHM_RATIO` (2.0) × the frame's PSF, `mag_err` at most `VARIABILITY_MAX_MAG_ERR` (0.1), not near the edge — and binary/variable-star changes are judged only against epochs from the same camera and plate scale; on the M51/M63/M82 run 287 `VARIABLE_STAR`s were knots in M51's disc measured through two telescopes, faint forced-photometry stars and edge stars

## 1.5.0

### Minor Changes

- Astrometry: plate solves include SIP distortion terms (`ASTAP_SIP_ENABLED`, default on) and the archived header keeps them — on a 2° field the linear solve put stars 14–28″ off their catalog positions in the outer third of the frame, so they went unmatched and became `UNKNOWN`/`MOVING_UNKNOWN`; re-analyze wide-field frames after deploying
- Subtraction: references are put on the new frame's flux scale by the stars both share, not only by exposure time and gain — transparency differing between nights (0.17 mag on M51) left every star in the difference image
- Subtraction: when both frames carry SIP terms, a reference is resampled through the two plate solves instead of astroalign's affine fit (`SUBTRACTION_ALIGN_BY_WCS`, default on) — a wide field's distortion is not affine, and references from another night left residuals across its edges
- Anomalies: a subtraction candidate beside a catalogued star of the same brightness is suppressed as that star's residual in every branch (it reached `SPACE_DEBRIS`, `MOVING_UNKNOWN` and `VARIABLE_STAR`), and is never compared by magnitude with the history around it — that history is the neighbouring star's (324 of the 572 `VARIABLE_STAR` on the M51/M63/M82 run were such residuals)
- Anomalies: `SUPERNOVA_CANDIDATE` for a new source needs a subtraction candidate on the galaxy — an ordinary detection matched to a galaxy is the galaxy itself, first detected on a deeper frame
- Analysis: a Light or Flat frame without a `FILTER` header takes its filter from the file name (`…_Light_R_300_secs_…`) or its directory (`Light/R/`), when that is a known filter, and records it in the frame's `FILTER` card — such frames used to be archived under `NONE` and left out of every same-filter comparison and reference stack (177 M51 frames of 2022); frames already archived under `NONE` have lost the capture path, so they recover their filter only when re-ingested from the original files
- Docker: the worker's `stop_grace_period` is 10 min (was 5) — posting a frame's sources may now take up to 3 × `API_SOURCES_TIMEOUT_SEC`
- After deploying: re-run `ANALYZE` on all frames (archived headers get SIP; a frame's WCS resampling applies to the references already re-analyzed), then `DETECT_ANOMALIES` on all of them — each run replaces that frame's anomalies

### Patch Changes

- Finder charts: a source with more than `CHART_MAX_EPOCHS` epochs shows that many spread evenly in time over its whole history (first and last always included), instead of only the most recent ones
- Subtraction: an unsolved (QC-failed) archived frame is screened by its header plate scale (`XPIXSZ` + `FOCALLEN`) — it used to count as "scale unknown", so the QC fallback could stack another telescope's frames into the reference
- 8-bit frames (`BITPIX=8`): saturation is detected at the file's own ceiling (255) instead of `SATURATION_ADU`, photometry stays uncalibrated (a stretched export's magnitudes put faint stars ~1 mag too bright), and subtraction never mixes 8-bit and deeper frames in one reference stack (also for one-shot-colour RAW8 captures, whose depth survives the superpixel conversion in `CFABITPX`/`CFASATLV`) — re-analyze existing 8-bit frames (and re-run anomaly detection on their objects) after deploying
- API: anomaly-detection history is fetched in chunks of `HISTORY_BATCH_MAX_POSITIONS` (default 100) positions grouped by declination, so a frame of a field observed hundreds of times no longer makes the API run out of memory (HTTP 500 → the detection re-queued as a task per frame)
- API: posting a frame's sources waits up to `API_SOURCES_TIMEOUT_SEC` (default 180 s) instead of 30 s — a timed-out post was retried while the first one was still being saved, and the two collided (HTTP 500 → the frame re-analyzed as a separate task); works best with observatory-api 1.3.1, which also makes such a collision harmless

## 1.4.0

### Minor Changes

- API: every request carries the pipeline's version (`X-Pipeline-Version`, from the top `CHANGELOG.md` heading), shown beside the pipeline's name on the API dashboard; the worker and watcher log it at startup (shown by observatory-api 1.3.0; older APIs ignore it)

### Patch Changes

- Analysis: cross-catalog duplicate removal takes milliseconds instead of 3–8 minutes per frame (same result)
- Subtraction: reference frames whose plate scale differs from the new frame's by more than `SUBTRACTION_REF_MAX_SCALE_DIFF` (default 5%) are no longer stacked — INDI writes the mount's name into `TELESCOP`, so two telescopes on one mount with the same camera used to be mixed
- Anomalies: a source is "near a galaxy" only for Simbad's galaxy object types (exact list) — red giants (`RG*`), globular clusters, nebulae and other types merely containing the letter G no longer raise `SUPERNOVA_CANDIDATE`; Seyfert, LINER, radio and low-surface-brightness galaxies now do; a fading `LSB`/`SBG` galaxy is no longer reported as `BINARY_STAR`

## 1.3.0

### Minor Changes

- Tasks: pipeline reports an intermediate RUNNING status for a task item right before processing starts, so the operator UI can show which file is currently being worked on instead of only queued/done; an item left RUNNING is redone like a PENDING one (requires observatory-api 1.2.0)

## 1.2.0

### Minor Changes

- Archive: Lights filed by object and filter (`{object}/{filter}/`, `NONE` without a filter), calibration under `_calibration/{night}/{type}/` with the camera instead of the object in the filename — laid out to serve as a read-only FTP root; run `tools/migrate_archive_layout.py` once after deploying (see README "File Organization")
- Subtraction: reference frames only from the same telescope and camera (`TELESCOP`/`INSTRUME`), with no fallback to other instruments

### Patch Changes

- Catalog preview: subtraction looks for references under the normalized object name and filter, as ingest archives them
- Subtraction: a re-analysed frame no longer costs its own reference stack a slot
- Frame deletion: a file already in `rejected` is no longer overwritten
- Photometry: when catalog matching corrects a systematic WCS offset, the solved WCS is shifted too — apertures, forced photometry and the archived header no longer sit off the stars by the correction
- Anomaly detection: an API outage while fetching history, coverage or a frame's sources no longer replaces the frame's stored anomalies with an empty or wrong set; detection is re-queued (history) or the item fails (sources)
- Catalog matching: an asteroid that takes over a catalogued star no longer becomes a zero-point reference with that star's Gaia magnitude
- Catalog matching: the WCS offset is found in fields straddling RA 0h; corrected RA stays within 0–360°
- Catalog cache: `CACHE_TTL_HOURS` from the API settings takes effect; an entry read from disk expires with its file; a malformed SkyBot answer is no longer cached
- Photometry: saturated stars are dropped before the reference quality screen, so a frame is no longer left uncalibrated when enough usable stars exist
- Astrometry: saturation is judged from the raw peak pixel instead of the peak plus the global sky, so saturated cores on a bright local background are flagged
- Photometry: pixel scale is the geometric mean of both axes everywhere, as in astrometry
- Anomaly detection: a near-edge subtraction candidate is judged on its difference-image SNR, not on an aperture SNR that photometry may not have measured
- Worker: an item report the API did not take is retried, and the task is re-queued instead of staying `RUNNING` (failed after `API_RECOVERY_MAX_ATTEMPTS` re-queues); an unexpected API response no longer crashes the worker with a task claimed
- Worker: a second `Ctrl+C`/SIGTERM exits at once even during a long CPU step; a terminal `Ctrl+C` no longer kills astap mid-solve
- Watcher: a restart no longer resubmits files that queued ANALYZE tasks already carry; a stop during the startup scan is handled; up to 1 minute to submit buffered files on stop
- Worker: graceful shutdown — on `docker compose stop`/`down` the item in progress finishes and an interrupted task goes back to the queue instead of staying `RUNNING`; the worker gets up to 5 minutes to stop
- Watcher: on `docker compose stop`/`down` the buffered files are submitted before exiting instead of being dropped by Docker's kill
- Docs: `.env.example` and README show the real `QC_SKY_BACKGROUND_MAX` default (50000)

## 1.1.0

### Minor Changes

- Logging: `watcher.log` and `worker.log` written to `HOST_DATA_DIR/logs` with size rotation (`LOG_DIR`, `LOG_FILE_MAX_MB`, `LOG_FILE_BACKUP_COUNT`), surviving container restarts and recreates; uncaught crashes are logged there too
- Docker: the containers' own json logs capped at 3 × 10 MB per service

### Patch Changes

- Catalog matching: a failed MPC/SkyBot query is retried (`SKYBOT_MAX_ATTEMPTS`, `SKYBOT_RETRY_DELAY_SEC`) with astroquery's HTTP cache off, so an intermittent malformed IMCCE answer no longer costs a frame its asteroid matching

## 1.0.1

### Patch Changes

- Docker: host data paths set by one `HOST_DATA_DIR` in `.env` (`/data` on Linux servers, `~/Developer/data` by default) — `docker-compose.yml` no longer edited per host
- Docker: `astap` archives for both amd64 and arm64 bundled, the right one picked automatically at build time
- Docker: `.env` and local tooling kept out of the image via `.dockerignore`

## 1.0.0

### Major Changes

- Watcher: picks up new FITS frames from the incoming folder and queues them for analysis in batches
- Worker: runs tasks from the observatory-api queue: analysis, anomaly detection, finder charts, catalog-match preview, frame deletion, restart
- Ingest: normalised file names and archive layout; calibration frames archived; Bayer colour frames converted to mono; stacked frames rejected
- Quality control: FWHM, elongation, sky background and star count; failed frames are still registered and archived with the reason
- Astrometry: offline plate solving with ASTAP, source extraction with satellite-trail masking
- Image subtraction: new frames differenced against a stack of archived frames of the same object
- Catalogs: cross-match with Simbad, Gaia DR3, 2MASS, Pan-STARRS and MPC/SkyBot, plus forced photometry at catalog positions
- Photometry: aperture photometry calibrated against Gaia, with per-filter colour terms
- Anomalies: asteroids, comets, supernova candidates, variable and binary stars, moving unknowns and space debris, with JPL Horizons ephemerides
- Finder charts: track, blink-strip and before/after charts with animated GIFs, uploaded to the API
- Settings: configuration fetched from the API at startup; failed API uploads are re-queued automatically
