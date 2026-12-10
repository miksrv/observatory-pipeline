"""
modules/catalog_matcher/_tap.py — one synchronous TAP query over httpx, shared
by every catalog read from a TAP service (Gaia DR3 at ESA and at ARI
Heidelberg, the ESA archive's copies of 2MASS and Pan-STARRS).

Why not astroquery's Gaia client: it silently truncates. `Gaia.ROW_LIMIT`
becomes `SELECT TOP n ... ORDER BY dist`, so a dense Milky Way cone stopped at
the n stars nearest the tile centre and the frame corners got no Gaia at all;
`ROW_LIMIT = -1` falls back to the server's 2000-row sync default; and without
an explicit `MAXREC` the ESA server caps a sync answer at 50 000 rows while
`QUERY_STATUS` stays `OK`. Here `MAXREC` is always given, so a server that
cuts the answer says `OVERFLOW` and the caller can refuse it. astroquery's TAP
client also sets no socket timeout (a silent archive once held the worker for
30 h); here every request has `GAIA_ARCHIVE_TIMEOUT_SEC`.

Internal helpers only — not part of this package's public surface.
"""

from __future__ import annotations

import io
import warnings

import httpx
from astropy.io.votable import parse as parse_votable
from astropy.table import Table

import config

# The ESA Gaia archive's synchronous TAP endpoint.
ESA_SYNC_URL = "https://gea.esac.esa.int/tap-server/tap/sync"


class TapQueryFailed(RuntimeError):
    """A TAP service answered, but not with a usable, complete result."""


class TapOverflow(TapQueryFailed):
    """The answer reached its `MAXREC`: the cone holds more rows than were allowed."""


def _archive_timeout() -> float | None:
    """`GAIA_ARCHIVE_TIMEOUT_SEC` as an httpx timeout; 0 or less = none."""
    timeout = config.GAIA_ARCHIVE_TIMEOUT_SEC
    return timeout if timeout > 0 else None


def query(url: str, adql: str, maxrec: int, *, service: str) -> Table:
    """
    Run `adql` against the TAP sync endpoint `url` and return the first table.

    `maxrec` is always sent (see the module docstring). Raises on a transport
    or HTTP error (httpx errors), on a body that is not a VOTable (ESA served
    a 200 HTML maintenance page during the DR4 release), on
    `QUERY_STATUS = ERROR`, and on `OVERFLOW` (`TapOverflow`); `service` only
    names the endpoint in those messages.
    """
    response = httpx.post(
        url,
        data={
            "REQUEST": "doQuery",
            "LANG": "ADQL",
            "FORMAT": "votable",
            "MAXREC": str(maxrec),
            "QUERY": adql,
        },
        timeout=httpx.Timeout(_archive_timeout()),
    )
    response.raise_for_status()
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            votable = parse_votable(io.BytesIO(response.content))
        statuses = [
            str(info.value).upper()
            for resource in votable.resources
            for info in resource.infos
            if info.name == "QUERY_STATUS"
        ]
        if "ERROR" in statuses:
            raise TapQueryFailed(f"{service} reported a query error")
        if "OVERFLOW" in statuses:
            raise TapOverflow(f"{service}: answer exceeded MAXREC={maxrec}")
        return votable.get_first_table().to_table(use_names_over_ids=True)
    except TapQueryFailed:
        raise
    except Exception as exc:  # astropy raises a variety of parse errors on an HTML/garbled body
        raise TapQueryFailed(f"{service} did not answer with a VOTable ({type(exc).__name__}: {exc})") from exc
