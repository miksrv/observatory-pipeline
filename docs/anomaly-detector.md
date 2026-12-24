# Anomaly Detector Mechanics (`modules/anomaly_detector/`)

This document explains in detail how `modules/anomaly_detector/` works — the
pipeline's central "science" component, which compares sources detected in a frame
against observation history and classifies them into anomaly types.

A package, not a single file — split by concern (`types.py`, `_otypes.py`,
`_geometry.py`, `_history.py`, `_movement.py`, `_prefetch.py`, `_classify.py`,
`_ephemeris_resolution.py`, `_detect.py`; see that package's own `__init__.py`
docstring for the exact map). This document describes the mechanics function-by-function
regardless of which of those files each one lives in — the public surface
(`detect()`, `AnomalyType`) is unaffected by the split.

For the overall pipeline context and the full module list, see
[../CLAUDE.md](../CLAUDE.md) and [../README.md](../README.md).

---

## Entry point

```python
await anomaly_detector.detect(frame_id, sources, catalog_matches, frame_meta) -> list[dict]
```

Called from `pipeline.py` after `photometry.measure()`, and after
`api_client.post_sources()` has returned `source_ids` for each source (see Steps 12–13
in `CLAUDE.md`). The input source list has already been through:

- plate solving and source extraction (`modules/astrometry/`, sources flagged `saturated=True`
  when their peak ADU reaches `SATURATION_ADU`, and `near_edge=True` when their pixel
  position falls within `EDGE_MARGIN_FRAC` of any frame edge — see the `SPACE_DEBRIS`
  branch below),
- optional image subtraction (`subtraction.py`, candidates flagged `_from_subtraction=True`;
  the vicinity of any saturated pixel is masked out of diff-image detection before
  candidates are even produced — see docs/ISSUES.md #1, #2),
- catalog cross-matching (`modules/catalog_matcher/`: Simbad, Gaia DR3, 2MASS, Pan-STARRS DR1, MPC),
- photometry (`photometry.py`, `mag` field, set by `pipeline.py` to `mag_calibrated` when the
  source was calibrated, `None` otherwise — never the raw `mag_instrumental`, which has no
  absolute zero-point).

The output is a list of anomaly dicts ready to be sent to `POST /frames/{id}/anomalies`.
`FIRST_OBSERVATION` and `KNOWN_CATALOG_NEW` are **never included** in this list — they
are only logged (`logger.debug`), since they are not an actionable signal.

---

## Batch API prefetch

A key architectural feature: instead of one HTTP request per source (`O(N)`), the
module makes **at most three** batch requests for the entire frame (`O(1)`), concurrently via
`asyncio.gather`, each shaped to what its consumer reads:

1. `POST /sources/near/batch`, **narrow** — every source's own position, radius
   `MATCH_CONE_ARCSEC`, every epoch: the existence check and the light curve.
2. `POST /sources/near/batch`, **wide** — only the *uncatalogued* sources (the only ones that
   reach the moving-object test), radius `max(MOVING_CONE_ARCSEC, MOVING_CONE_MAX_ARCSEC)`, with
   `uncatalogued_only: true` so only uncatalogued/MPC history comes back. A catalogued star does
   not move; a missing detection of one tonight is a non-detection, not a vacated position.
   Skipped when every source is catalogued.
3. `POST /frames/covering/batch` — which `0.1°×0.1°` tiles (`_tile_key()`) earlier frames covered.

Important: **history is fetched for every source without exception**, including
already catalog-matched ones — it's needed not only to detect position shifts (movers)
but also to compute `delta_mag` for already-known variable/binary stars and galaxies.
(An earlier revision skipped this for catalog-matched sources, which made
`VARIABLE_STAR`/`BINARY_STAR`/the "brightening" branch of `SUPERNOVA_CANDIDATE`
permanently unreachable — fixed; see git history if you need the details.)

If both batch requests come back empty, it's either the very first frame of this sky
area, or an API failure; a warning is logged.

`POST /sources/near/batch` returns each historical detection's `filter` (see docs/API.md section
6), resolved server-side from the frame it came from. `_classify_source_sync()` uses this — via
`_same_filter_history()` — to restrict the **magnitude** comparison (`median_hist_mag`/`delta_mag`)
to detections observed through the *same* filter as the current source (`source["_filter"]`,
attached by `pipeline.py`). A star's brightness in one filter isn't directly comparable to another
(a color term, not real variability — see CLAUDE.md's "Filters — real astronomy context"), so
comparing across filters would misfire `VARIABLE_STAR`/`BINARY_STAR`/the brightening branch of
`SUPERNOVA_CANDIDATE` on an ordinary filter change between epochs. This restriction applies ONLY to
the magnitude comparison — the **existence** check below (`n_history`, `n_coverage`, deciding
`FIRST_OBSERVATION`/`UNKNOWN`/`KNOWN_CATALOG_NEW`) stays filter-agnostic, since a position already
detected in a different filter is still a real prior detection, not evidence of a brand-new source.

---

## Process diagram

```mermaid
flowchart TD
    Start(["detect(frame_id, sources,\ncatalog_matches, frame_meta)"]) --> Empty{"sources\nempty?"}
    Empty -- yes --> ReturnEmpty(["return []"])
    Empty -- no --> Prefetch["_prefetch_history_data()\nup to 3 batch requests in parallel:\nnear/batch narrow (every source)\nnear/batch wide (uncatalogued only)\nframes/covering/batch (0.1° tiles)"]

    Prefetch --> Loop["for each source:\n_classify_source_sync()"]

    Loop --> P1{"catalog_name\n== 'MPC'?"}
    P1 -- yes --> Asteroid["ASTEROID / COMET\n(by object_type)\n⚑ _needs_ephemeris=True"]

    P1 -- no --> Residual{"subtraction candidate within the MATCH_CONE\nof an MPC object, or beside a catalogued star\nat most 1 mag brighter or 2 mag fainter?\n(_is_residual_of_catalogued_star)"}
    Residual -- yes --> Suppressed
    Residual -- no --> Halo{"uncatalogued, unsaturated, within\nSATURATED_HALO_RADIUS_FWHM x the FWHM\nof a saturated source?\n(_in_saturated_halo)"}
    Halo -- yes --> Suppressed
    Halo -- no --> Sat{"catalog_name is None\nAND saturated == True?"}
    Sat -- yes --> NewBright{"_could_be_a_new_bright_object()?\n(round, not near_edge, area covered,\nno history at all here)"}
    NewBright -- no --> Suppressed(["suppressed — return None\n(bright-star/subtraction artifact,\nnot a real transient)"])
    NewBright -- "yes (possible nova —\nclassified, magnitude unmeasurable)" --> NoHist
    Sat -- no --> NoHist{"catalog_name is None\nAND no history within MATCH_CONE_ARCSEC\nof the CURRENT position?"}
    NoHist -- yes --> Trail{"elongation > trail threshold?\n(SPACE_DEBRIS_ELONGATION_MIN=3.0,\nor the higher SPACE_DEBRIS_EDGE_\nELONGATION_MIN=6.0 if near_edge —\ncoma inflates elongation near the\nframe edge; see below)"}
    Trail -- yes --> SpaceDebris["SPACE_DEBRIS\n(recorded, not an alert)"]
    Trail -- no --> Vacated{"a wide-cone (MOVING_CONE_ARCSEC)\nhistorical position has vacated\n(no source in THIS frame near it)?"}
    Vacated -- yes --> MovingUnknown["🔔 MOVING_UNKNOWN"]

    NoHist -- no --> Coverage{"n_coverage == 0?\n(sky area never\nimaged before)"}
    Vacated -- no --> Coverage
    Coverage -- yes --> FromSub{"_from_subtraction\n== True?"}
    FromSub -- no --> FirstObs["FIRST_OBSERVATION\n(not an anomaly, logged only)"]
    FromSub -- yes --> SubEdge{"near_edge AND NOT\n_survives_edge_zone()?"}
    SubEdge -- yes --> Suppressed
    SubEdge -- no --> SubCatalog{"catalog_name\nis not None?"}
    SubCatalog -- yes --> SubKnown["known catalog match\n(not an anomaly — most likely\nan astroalign registration\nresidual near a real object;\nsee 'camera rotation' below)"]
    SubCatalog -- no --> UnkNewArea["🔔 UNKNOWN\n(subtraction already confirmed\nnovelty despite\nno coverage record)"]

    Coverage -- no, area\nwas covered --> History{"n_history == 0?\n(no prior detection\nwithin MATCH_CONE_ARCSEC)"}

    History -- yes --> Galaxy{"subtraction candidate\non a Simbad galaxy?\n(_is_galaxy AND _from_subtraction)"}
    Galaxy -- yes --> SNnew["🔔 SUPERNOVA_CANDIDATE\n(new point source,\nno baseline to compare)"]
    Galaxy -- no --> InCatalog{"catalog_name\nis not None?"}
    InCatalog -- no --> CovEdge{"near_edge AND NOT\n_survives_edge_zone()?"}
    CovEdge -- yes --> Suppressed
    CovEdge -- no --> UnkNoCat["🔔 UNKNOWN\n(not found in\nany catalog)"]
    InCatalog -- yes --> KnownNew["KNOWN_CATALOG_NEW\n(known object, was simply\nbelow detection threshold\nbefore; not an anomaly)"]

    History -- no, has\nhistory --> HistSub{"_from_subtraction?"}
    HistSub -- yes --> NoAnomaly
    HistSub -- no --> DeltaMag["delta_mag = mag − median(\n_same_filter_history(history).mag)\n(only same-filter epochs — see below)"]
    DeltaMag --> Changed{"_is_significant_delta():\nabs(delta_mag) > DELTA_MAG_ALERT\nAND > VARIABILITY_SIGMA x noise\n(mag_err ⊕ same-filter scatter)?"}
    Changed -- no --> NoAnomaly(["no anomaly"])
    Changed -- yes --> Bright{"delta_mag < 0\n(got brighter)\nAND near a galaxy?"}
    Bright -- yes --> Extended{"extended?\n(FWHM > VARIABILITY_MAX_FWHM_RATIO\nx frame PSF)"}
    Extended -- no --> SNbright["🔔 SUPERNOVA_CANDIDATE\n(already-known host\nbrightened)"]
    Extended -- yes --> NoAnomaly
    Bright -- no --> Optics["re-judge the change against\n_same_optics_history()\n(epochs from other optics dropped)"]
    Optics --> Binary{"Simbad object_type\nindicates a\ndouble/eclipsing binary?"}
    Binary -- yes --> BinaryStar["BINARY_STAR"]
    Binary -- no --> Variable{"Simbad object_type\nindicates a\nvariable star?"}
    Variable -- yes --> VarStar["VARIABLE_STAR\n(catalog-classified)"]
    Variable -- no --> LightCurve{"well-measured point source\n(_light_curve_unmeasurable() is None)\nAND own light curve:\n>= VARIABILITY_MIN_EPOCHS epochs\nAND abs(delta_mag) >\nVARIABILITY_SIGMA x scatter?"}
    LightCurve -- yes --> VarStarLC["VARIABLE_STAR\n(light-curve based —\nno catalog label needed)"]
    LightCurve -- no --> NoAnomaly

    Asteroid --> Collect["build anomaly dict\n(source_id, ra, dec, mag,\ndelta_mag, notes, ...)"]
    SpaceDebris --> Collect
    MovingUnknown --> Collect
    UnkNewArea --> Collect
    SNnew --> Collect
    UnkNoCat --> Collect
    SNbright --> Collect
    BinaryStar --> Collect
    VarStar --> Collect
    VarStarLC --> Collect

    Collect --> Ephem["_resolve_ephemerides()\nfor everything flagged\n_needs_ephemeris=True:\nparallel ephemeris.query()\nvia JPL Horizons"]
    Ephem --> Return(["return list[dict]\nanomalies (excluding FIRST_OBSERVATION\nand KNOWN_CATALOG_NEW)"])

    FirstObs -.-> LogOnly(["logged only, not\nin the output list"])
    KnownNew -.-> LogOnly
    NoAnomaly -.-> LogOnly2(["None — excluded\nfrom the output list"])
    Suppressed -.-> LogOnly2
```

🔔 — the type is a member of `_ALERT_TYPES` and is logged with `logger.warning`
("ALERT") rather than `logger.info`/`logger.debug`.

---

## Frame-level artifacts (`_artifacts.py`)

Before classifying anything `detect()` looks at the frame as a whole. Once at least
`FRAME_ARTIFACT_MIN_SOURCES` (5, `0` disables) sources show the same artifact, they are left out
of classification (logged as "Not classified"). Both need the frame's PSF, so they run only when
the frame's stored record is available. The stored value is QC's, measured before the plate solve:
when it differs from the frame's own catalogued stars by more than 1.5 times (no scale in the
headers, wrong optics), the stars' median width is used instead, here and by every other PSF
check (`checked_psf()`).

- **Star residuals** (`star_residuals()`): uncatalogued subtraction candidates within 4 PSF of a
  catalogued star, all at one common offset (±0.5 PSF), beyond what chance gives in a crowded
  field. The frame's PSF differs from the references' (a drift, a tilt), so every bright star
  leaves the same leftover: 180 of 185 candidates on NGC6888 OIII 2024-05-29T20-56-06, all 107 on
  NGC891 B 2020-11-19T21-16-57. Unlike the per-source residual rule it ignores brightness. A real
  transient beside a star lies at its own offset and is classified.
- **Nebula knots** (`nebula_knots()`): in a frame with that many uncatalogued detections wider than
  1.5 PSF across their *narrow* side, every ordinary uncatalogued detection that is not point-like
  is part of the nebula. A narrow trail and a star-like source stay. Known losses: an unknown comet
  in front of a nebula, and a transient blended with it into a wider detection.

## Classification priority (important!)

Branches are checked in a fixed order inside `_classify_source_sync()` — as soon as
one condition matches, the function returns and no further checks run:

1. **MPC match** — `catalog_name == "MPC"` → `ASTEROID`/`COMET`, regardless of history
   or coverage.

   Then two checks drop a detection that is part of something already accounted for:
   - `_is_residual_of_catalogued_star()` — a subtraction candidate within
     `MATCH_CONE_ARCSEC` of an MPC object is the mover's own image in the difference image
     (any shape or brightness: a comet's coma makes it diffuse); one beside a catalogued
     star of about the same brightness is that star's residual. The residual radius is
     `SUBTRACTION_RESIDUAL_RADIUS_FWHM` × the wider of the candidate's and the star's FWHM
     — the star's counts only when it is a point source against the frame's PSF, so a
     galaxy never stretches the radius over a supernova beside it. A smeared frame
     (Haumea 2024-05-28T20-11-23, 2026-10-28) had 6.6″ stars with sharp residuals 6.8″
     from them, which the candidate's own 2.3″ FWHM missed.
   - `_in_saturated_halo()` — an uncatalogued, unsaturated detection within
     `SATURATED_HALO_RADIUS_FWHM` × the FWHM of a saturated source in the same frame is a
     fragment of its halo or diffraction spikes. Saturated trails (elongation over
     `SPACE_DEBRIS_ELONGATION_MIN` — a streak's FWHM is its length) and galaxies (a saturated
     nucleus beside a supernova) are not used as halo sources. The saturated source's FWHM grows with its
     brightness, so the radius does too, whatever the optics. Such fragments wander with the
     seeing and read as "shifted" — 43 `MOVING_UNKNOWN` around the Pleiades and 3 around
     Vesta (V=6) on the 2026-10-28 run.
2. **Saturated, unmatched source** — `catalog_name is None` and `saturated == True` →
   suppressed (`return None`, no anomaly record) **unless**
   `_could_be_a_new_bright_object()` holds: the source is round
   (`0 < elongation ≤ STAR_ELONGATION_MAX`), not `near_edge`, and has no historical
   detection at all at a position that prior frames *did* cover (`n_coverage > 0`). Such a
   source — a candidate nova, outburst or fireball, which has no catalog match by
   definition and saturates if it matters at all — is not suppressed but falls through to
   bullets 3–4 below like any other uncatalogued source (in practice `UNKNOWN`, or
   `MOVING_UNKNOWN` if wide-cone evidence also shows it moved), with no usable magnitude
   (audit 2026-08-18, finding M4). The exemption cannot rest on `_from_subtraction`:
   `modules/subtraction.py` masks the vicinity of every saturated pixel, so a saturated
   transient never becomes a subtraction candidate. A saturated star leaves
   large `astroalign` residual artifacts around it even under near-perfect
   registration (see `modules/subtraction.py`'s saturation masking), and an
   uncatalogued detection sitting on top of one is overwhelmingly that artifact, not
   a real transient or mover — see docs/ISSUES.md #1, #2. This check runs *before*
   the position-shift check below, so a suppressed saturated artifact can never become
   `MOVING_UNKNOWN`/`SPACE_DEBRIS` either (an exempted one cannot become `SPACE_DEBRIS`:
   it is round by construction). Scoped to `catalog_name is None` only: a
   saturated source that *is* MPC- or Simbad-matched (bullet 1, or the history-based
   branches below) is a legitimate detection and is unaffected — it just never gets a
   usable `magnitude`, since `photometry.py` never measures a saturated source.
3. **Unmatched, no detection at the current position** — `catalog_name is None` and (a)
   no historical detection within `MATCH_CONE_ARCSEC` (5″) of the source's *current*
   position. From here the branch splits on `elongation` against a threshold that is
   itself edge-aware — `SPACE_DEBRIS_ELONGATION_MIN` (3.0 default) for an ordinary
   source, or the higher `SPACE_DEBRIS_EDGE_ELONGATION_MIN` (6.0 default) whenever the
   source is flagged `near_edge` (set by `modules/astrometry/_extraction.py`/`modules/subtraction.py`
   from the detection's own pixel position vs. `EDGE_MARGIN_FRAC` — coma and other
   off-axis aberrations progressively stretch a perfectly ordinary, non-moving star's PSF
   toward the edges/corners of a wide-field frame, inflating its measured elongation for
   purely optical reasons; real incident, 2026-08-07, `T_CrB` frames: 4 frames produced
   305 anomalies, the vast majority coma-elongated but otherwise ordinary corner stars
   firing this exact shortcut):
   - **`elongation` above that threshold** → `SPACE_DEBRIS` immediately, with no further
     evidence required. A satellite/debris trail's entire visible track — both
     "endpoints" — exists within this single exposure; it never had a *prior* detection
     anywhere nearby whose position could be shown to have vacated (see condition (b)
     below), so requiring that proof meant a genuine trail could never satisfy it and
     always fell through to generic `UNKNOWN` instead (real incident, 2026-08-07,
     `C_2020_R4_ATLAS` frames: several frame-spanning trails were reported `UNKNOWN`
     with a `stamp_strip`/blink chart rather than `SPACE_DEBRIS` with a `track`
     chart). Elongation alone is treated as sufficient trail evidence here — but a
     genuine trail is typically far more elongated than coma alone produces, so raising
     the bar near the edge (rather than removing the elongation-alone shortcut there
     entirely) keeps real edge-of-frame trails detectable while filtering out the
     aberration.
   - **`elongation` at or below that threshold** → also requires (b): a historical
     detection within the wider moving-object cone whose own position is no
     longer occupied by anything else in *this* frame (`_is_still_occupied()` is `False`
     for it) → `MOVING_UNKNOWN`. Otherwise falls through to bullet 4 below.

     That cone is sized **per candidate**, not once for the whole search
     (`_movement._find_wide_history()` / `_wide_cone_radius_arcsec()`):
     `MOVING_CONE_ARCSEC` (120″) is its floor, extended to
     `MOVING_RATE_ARCSEC_PER_MIN × elapsed minutes` for a historical detection recent
     enough to be worth extending for (`MOVING_EXTEND_MAX_GAP_MIN`), and capped at
     `MOVING_CONE_MAX_ARCSEC`. How far an object can legitimately have moved between
     two frames is a rate times a time gap, not a constant: with a fixed 120″ radius,
     an object that moved further than that between frames had its own previous
     position outside the search entirely, so (b) could never be satisfied and a
     genuine fast mover fell through to a plain `UNKNOWN` — no track chart, no
     ephemeris — or was dropped as `FIRST_OBSERVATION` (audit 2026-08-18, finding H3).
     Both bounds exist because the cone's false-positive risk grows with its area;
     without them the extension would degenerate into a permanently wide cone, which
     is exactly the failure condition (b) itself was added to fix.

   Condition (b) alone (an earlier revision's entire check, applied to both
   `MOVING_UNKNOWN` and `SPACE_DEBRIS`) is true near almost any populated field
   regardless of real motion: `MOVING_CONE_ARCSEC` covers enough sky that some
   unrelated historical detection — a neighbouring star, a galaxy smudge, anything
   ever recorded nearby — is virtually always present there. That made ordinary
   sub-arcsecond centroid/seeing noise on an otherwise-static source indistinguishable
   from a real mover, as long as *anything else* happened to be within 120″ (real
   incident, 2026-08-06 — see docs/ISSUES.md #1). Condition (a) requires the source's
   *own* current position to be genuinely new, and the "vacated" check in (b) requires
   the *candidate's* old position to have genuinely emptied out — a persistent
   neighbour that's still detected at its own spot in this frame no longer counts as
   evidence that anything moved. This remains the standard for `MOVING_UNKNOWN`
   (slow, point-source-like movers that persist across multiple frames); `SPACE_DEBRIS`
   no longer needs it, per the elongation shortcut above — the opposite failure mode
   (a *recurring* elongated artifact or extended object sitting at the exact same
   position every frame) is still excluded by condition (a) alone, since such a source
   fails "no historical detection within `MATCH_CONE_ARCSEC`" and never reaches this
   branch at all.
4. **Stationary sources** — decided next by coverage (`coverage`) and local history
   (`history`, `MATCH_CONE_ARCSEC` cone):
   - no coverage at all → `FIRST_OBSERVATION` (not an anomaly), except when
     `_from_subtraction=True` → then `UNKNOWN` (subtraction already proved novelty at
     the pixel level, so missing API coverage doesn't override that) — **unless**
     `catalog_name is not None`, in which case it's a known object (not an anomaly at
     all), most likely an ordinary astroalign registration residual near it rather
     than a real transient (real incident, 2026-08-14, source_id
     `6a7cfbae64e706.89320404`, a Gaia DR3 star; see CLAUDE.md's "camera rotation"
     discussion);
   - covered, no history, a **subtraction candidate** matched to a galaxy (Simbad OTYPE) →
     `SUPERNOVA_CANDIDATE`. An ordinary detection matched to a galaxy *is* the galaxy — a
     faint one detected tonight and not on shallower frames — and falls through to
     `KNOWN_CATALOG_NEW`;
   - covered, no history, not in any catalog → `UNKNOWN` — **suppressed** instead when
     `near_edge` (coma shifts the centroid off the star's catalog position so matching
     misses it), unless `_survives_edge_zone()` holds: a subtraction candidate that is
     round (`elongation ≤ SUBTRACTION_EDGE_ELONGATION_MAX`) and strong
     (`snr ≥ SUBTRACTION_EDGE_SNR_MIN`). The same exemption applies to the
     no-coverage subtraction `UNKNOWN` above, which is likewise suppressed when
     `near_edge` otherwise (audit 2026-08-18, finding H11). An ordinary (non-subtraction)
     near-edge detection never qualifies;
   - covered, no history, in a catalog (not a galaxy) → `KNOWN_CATALOG_NEW` (not an anomaly);
   - has history, subtraction candidate → nothing: its magnitude is aperture photometry at
     a residual's centroid, and the cone's history is usually a neighbouring star's (M51 L
     2025-04: a residual 4" from a 13.5 mag star read as the star fading by 0.7 mag, ~50
     times per frame). A known source's change is judged on its own normal detection;
   - has history → compare `delta_mag = mag − median(same_filter_history.mag)` — only
     history entries observed through the same filter as this source, via
     `_same_filter_history()` — via `_is_significant_delta()`: the change must exceed
     `DELTA_MAG_ALERT` (default 0.5) **and** `VARIABILITY_SIGMA` × the source's own noise
     (its `mag_err` and its same-filter historical scatter added in quadrature). With no
     usable noise estimate the flat floor applies alone (audit 2026-08-18, finding M3). No
     same-filter history at all → `delta_mag` stays `None`, same as an uncalibrated
     source. If the change is significant:
     - a change near a galaxy only counts when the source **brightened**, i.e.
       `delta_mag < 0` → `SUPERNOVA_CANDIDATE` (checked first — takes priority over
       binary/variable stars), unless the source is extended (FWHM over
       `VARIABILITY_MAX_FWHM_RATIO` × the frame's PSF): that is the galaxy's own detection,
       whose aperture takes in more of the galaxy as the seeing widens — M74's nucleus read
       0.6–1.0 mag "brighter" on the 2026-10-28 run. A supernova in it is a point source of its
       own, or a subtraction candidate;
     - the branches below re-judge the change against `_same_optics_history()`: epochs
       whose frame was taken with another camera or a plate scale more than
       `SUBTRACTION_REF_MAX_SCALE_DIFF` off this frame's are dropped (`detect()` marks each
       history row `_same_optics` from the stored frame records, `_frames.py`; an unknown
       frame is kept). On the 2026-10-22 run the 2025 M51 frames (1.53″/px) read the
       galaxy's knots up to a magnitude brighter than the 2022 history (0.50″/px). The
       brightening `SUPERNOVA_CANDIDATE` above keeps the whole same-filter history, so no
       alert depends on which telescope took the earlier epochs;
     - otherwise, if Simbad classifies the object as a double/eclipsing binary
       (`**`, `EB`, `SB`) → `BINARY_STAR`;
     - otherwise, if Simbad classifies the object as a variable
       (`V*`, `RR`, `Cep`, `BY`, `RS`, `Ell`, `bL`) → `VARIABLE_STAR`;
     - otherwise, if the source's **own** same-filter light curve establishes a baseline
       — at least `VARIABILITY_MIN_EPOCHS` (default 3) epochs — and `abs(delta_mag)`
       exceeds `VARIABILITY_SIGMA` (default 3.0) times that baseline's own robust scatter
       (`_history_mag_scatter()`, a MAD-derived 1σ equivalent) → `VARIABLE_STAR`, with
       notes stating the classification came from the light curve rather than a catalog.
       Not applied to an extended object (`_is_galaxy(object_type)`): a galaxy's or
       cluster's aperture magnitude moves with seeing and aperture size, not with the
       object — NGC 4370/4341 were reported this way on the 2026-09-22 test run. A galaxy
       brightening is the `SUPERNOVA_CANDIDATE` branch above; a "fading" one is nothing.
       Nor to a measurement too poor to carry the claim (`_light_curve_unmeasurable()`):
       a Simbad cluster or interstellar-matter type (`_is_non_stellar()`: `Cl*`, `MoC`,
       `HII`, ...), a FWHM over `VARIABILITY_MAX_FWHM_RATIO` × the frame's PSF, a `mag_err`
       over `VARIABILITY_MAX_MAG_ERR` (forced photometry at the detection limit keeps only
       the epochs noise pushed up) or `near_edge`. On the 2026-10-22 M51/M63/M82 run these
       were nearly all of the 287 VARIABLE_STARs;
     - otherwise — no anomaly.

   The last of those exists because only `_simbad.py` ever writes a real OTYPE:
   `_gaia.py`, `_2mass.py` and `_panstarrs.py` all hardcode the generic `"STAR"`, which no
   OTYPE classifier matches. Without a catalog-independent path, a star known solely
   through Gaia DR3 — the overwhelming majority of any field — could change brightness by
   several magnitudes and still be dropped silently, so the Δmag detector could only ever
   re-confirm variability Simbad already knew about and could never discover any (audit
   2026-08-18, finding C1). Screening on the source's own scatter rather than on a flat
   threshold is what keeps an intrinsically noisy source (low SNR, blended neighbour,
   variable seeing) from alerting every night: a large `delta_mag` is unremarkable against
   a large scatter. `DELTA_MAG_ALERT` still applies on top as an absolute floor.

Simbad OTYPE tests used by the classifiers:

| Function | Match | OTYPEs |
|---|---|---|
| `_is_variable_star` | substring | `V*`, `RR`, `Cep`, `BY`, `RS`, `Ell`, `bL` |
| `_is_binary_star` | substring | `**`, `EB`, `SB` |
| `_is_galaxy` | exact (`_GALAXY_OTYPES`) | Simbad's `G` branch without the QSO/blazar subtree, plus `ClG`, `GrG`, `CGG`, `IG`, `PaG`, `PoG` and their candidates; short codes and long labels |

---

## Anomaly type table

| `anomaly_type` | When assigned | Alert? |
|---|---|---|
| `FIRST_OBSERVATION` | Sky area never observed before | No (logged only, not returned) |
| `KNOWN_CATALOG_NEW` | Not in history, but found in a catalog | No (logged only, not returned) |
| `VARIABLE_STAR` | Has history, significant Δmag (> `DELTA_MAG_ALERT` and > `VARIABILITY_SIGMA` × own noise), and either Simbad classifies it as a variable **or** the change exceeds `VARIABILITY_SIGMA` × the source's own same-filter historical scatter over ≥ `VARIABILITY_MIN_EPOCHS` epochs | No (logged) |
| `BINARY_STAR` | Has history, significant Δmag (as above), Simbad binary | No (logged) |
| `ASTEROID` | Matched in MPC/SkyBot, type "asteroid" | No (logged + ephemeris) |
| `COMET` | Matched in MPC/SkyBot, type "comet" | No (logged + ephemeris) |
| `SUPERNOVA_CANDIDATE` | New point source near a galaxy with no history, **or** an already-known, compact (not extended) galaxy brightening by a significant Δmag (as above) | **Yes** |
| `MOVING_UNKNOWN` | Position-shifted source, not in MPC, elongation at or below the trail threshold; not withdrawn by the alert confirmation (track moving with the pointing, or absent from every frame that should show it) | **Yes** |
| `SPACE_DEBRIS` | Not in MPC, no detection at current position, elongation above the trail threshold — `SPACE_DEBRIS_ELONGATION_MIN` (3.0), or `SPACE_DEBRIS_EDGE_ELONGATION_MIN` (6.0) if `near_edge` (single-exposure trail — position-shift evidence not required) | No (recorded so a fast mover's track is never erased and does not pollute `UNKNOWN`; an operator need not act on a satellite pass — decided 2026-09-22). The API mirrors this in its own `AnomalyModel::ALERT_TYPES` |
| `UNKNOWN` | New source outside any catalog in a covered area, or detected via image subtraction in an *uncovered* area **and** not matched to any catalog; not `near_edge` unless a round, strong subtraction candidate (`_survives_edge_zone()`); includes a saturated source exempted by `_could_be_a_new_bright_object()`; not withdrawn by the alert confirmation (absent from a later same-filter frame of its position) | **Yes** |

The list is fixed as `AnomalyType(str, Enum)` (in `types.py`) and must match
`AnomalyModel::ALLOWED_TYPES`/the `ENUM` constraint on the `observatory-api` side — the
two lists are kept in sync by hand (see `CLAUDE.md`, `modules/anomaly_detector/` section).

---

## Alert confirmation (`_confirm.py`)

After every source is classified, `_confirm_alerts()` checks the alerts against the other
frames of the same field taken within `ALERT_CONFIRM_WINDOW_MIN` (default 180, before and
after; 0 disables). It fetches, for the whole frame, the uncatalogued detections around
each candidate up to the end of the window (`POST /sources/near/batch` with
`uncatalogued_only` and `before_time` = obs_time + window), the frames covering it
(`POST /frames/covering/batch`, same `before_time`), and those frames' stored records
(`_frames.py`: one `GET /frames?object=` listing per field, `GET /frames/{id}` for the
rest, cached for an hour; a failed lookup is not cached).

**`MOVING_UNKNOWN`.** Every detection in the window that could be the object at another
time — more than `MATCH_CONE_ARCSEC` away, within a mover's reach over that gap
(`_wide_cone_radius_arcsec()`), at a position nothing in this frame occupies — gives a
pairing and a velocity:

- a pairing whose displacement equals the shift of the telescope pointing between the two
  frames (within `MATCH_CONE_ARCSEC`; both plate-solved, the same optics) is fixed on the
  sensor — a hot pixel, which a dithered
  sequence moves across the sky exactly as the pointing;
- a pairing that moved no more than 2 × `MATCH_CONE_ARCSEC` is left untested: motion and
  centroid scatter look alike there (a 13.9 mag "mover" on M63 moved 6″ in 15 min, and no
  known small body was within 0.25°);
- any other pairing is **confirmed** by a third detection on its straight line (tolerance
  `MATCH_CONE_ARCSEC` × the extrapolation factor, at most 3 cones), **refuted** by a frame
  that should show the object and does not — QC `OK`, plate-solved, the same filter, its
  predicted position inside the frame (`_covers()`: the inscribed circle less the edge
  margin) — and **untested** otherwise.

A refutation is then checked once more: a detection of any kind (`POST
/sources/near/batch` without `uncatalogued_only`) at a predicted position in the refuting
frame leaves the track untested — the mover may have been matched to a star it passed.

Confirmed → kept, the track in `notes`. Any pairing untested, or no pairing in the window
→ kept, "not confirmed yet" in `notes`. Only sensor-fixed pairings, or every pairing
refuted → withdrawn: the anomaly becomes what `_classify_source_sync(allow_moving=False)`
made of the same source (`_fallback`, a callable from `detect()`, run only now; usually
`UNKNOWN`), with the reason in `notes`, and is checked as that below. A sensor-fixed pairing
outweighs a pairing too short to mean anything. A request that fails withdraws nothing.
On the 2026-10-22 M51/M63/M82 run most of the 120 `MOVING_UNKNOWN`s were hot pixels or
cosmic rays paired with each other.

**`UNKNOWN`** must still be there: a nova stays for days, a cosmic ray, a hot pixel
(dithered away) or a subtraction residual does not. (`SUPERNOVA_CANDIDATE` is not checked:
a new one is a subtraction candidate matched to its host galaxy, which every later frame
detects at the same place, and nothing on the wire tells the two apart.)

- An uncatalogued detection within `MATCH_CONE_ARCSEC` in a later frame of the window → kept,
  confirmed. A catalogued one there → kept, untested: it says nothing either way.
- Otherwise, a straight track through it in the later frames (the `MOVING_UNKNOWN` test
  above) → it is a mover first seen here: reclassified `MOVING_UNKNOWN`. A possible track
  nothing can test → kept.
- Otherwise, a **later** frame that covers the position through the same filter, QC `OK`
  and plate-solved → withdrawn. Earlier frames never withdraw it: they showing nothing
  here is why it is new.
- Otherwise (no such frame yet) → kept, "not confirmed yet" in `notes`.

**Suspect frame.** `detect()` first counts the frame's ghost sources (`_ghost_sources()`):
uncatalogued, round (`STAR_ELONGATION_MAX`), PSF-sized (≤ 1.5 × the frame's PSF),
unsaturated, not from subtraction, brighter than `SUSPECT_FRAME_MAG` (15). Gaia is complete
far below that, so `SUSPECT_FRAME_MIN_SOURCES` (3) or more of them are copies of real stars
— a mount jump, a double exposure, a drifting frame. In such a frame (logged at WARNING)
every alert the check above leaves "not confirmed yet" is withdrawn instead; a confirmed one
stands. On the 2026-10-22 run three frames had 4–23 ghost sources and the other 519 at most
one (M82 G 2020-08-21T22-34-31 alone posted 32 alerts).

**Diffuse subtraction candidate.** A subtraction candidate wider than
`SUBTRACTION_DIFFUSE_FWHM_RATIO` (2.5) × the frame's PSF is held to the same rule: it stands
only when confirmed (`_needs_confirmation()`). On the 2026-10-22 run 60 alerts were such
blobs, 3–20 × the PSF, over pure noise in the frame itself. A new comet is diffuse too, but
still there in the next frames; a known one is matched through MPC first. For the same
reason a diffuse candidate is never taken for a star's residual
(`_is_residual_of_catalogued_star()`): its FWHM would stretch the residual radius over
any star within a minute of arc.

So an alert from a sequence's last frame, or from detection run before the next frames
were ingested, stands as before (unless its frame is suspect or it is diffuse); running `DETECT_ANOMALIES` once a night's frames are all
in gives the check its evidence.

---

## Ephemeris resolution

After all sources are classified, `_resolve_ephemerides()` concurrently
(`asyncio.gather`) calls `ephemeris.query(designation, obs_time)` for every anomaly
flagged `_needs_ephemeris=True` (i.e. only `ASTEROID`/`COMET`) and fills in the
`ephemeris` field. The internal `_needs_ephemeris` sentinel is removed from the final
dicts before they're returned.

---

## Returned item format

```python
{
    "anomaly_type":    AnomalyType,       # see table above
    "source_id":       str | None,        # sources.id, from _source_id (see pipeline.py Step 12)
    "ra":              float,
    "dec":             float,
    "magnitude":       float | None,
    "delta_mag":       float | None,      # None for MPC / moving sources
    "mpc_designation": str | None,
    "ephemeris":       dict | None,       # filled by _resolve_ephemerides()
    "notes":           str,               # human-readable explanation
}
```

---

## Error handling

- A failure in the batch history/coverage prefetch (`_prefetch_history_data`) — an
  exception, or an API request reported as `None` — raises `HistoryUnavailable`.
  Classifying without history would read every source as never observed, and the
  caller would replace the frame's stored anomalies with that; `pipeline.py` posts
  nothing and re-queues `DETECT_ANOMALIES` instead.
- A failure classifying a single source (`_classify_source_sync`) is caught at the
  loop level in `detect()` — the rest of the frame's sources are still processed normally.

---

## Known limitations

- There is no magnitude threshold for `UNKNOWN` — very faint sources (mag > 20) that
  aren't even in Pan-STARRS DR1 are still unconditionally flagged `UNKNOWN`. A
  `FAINT_UNCATALOGUED` classification is not implemented yet (see Known Issues #1 in
  [../CLAUDE.md](../CLAUDE.md)).
- Both "galaxy" branches (`SUPERNOVA_CANDIDATE`) use the same `MATCH_CONE_ARCSEC`
  radius (5″ by default) — there is no separate, wider radius for extended galaxy disks.
- Whether the `UNKNOWN`/`MOVING_UNKNOWN` volume has dropped on real traffic is not yet
  measured — see `docs/ISSUES.md` #1.
