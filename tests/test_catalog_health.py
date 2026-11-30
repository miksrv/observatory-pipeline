"""
tests/test_catalog_health.py — the online catalog check (modules/catalog_health.py),
its report (api_client.post_catalog_status) and the worker thread that runs both.
"""

from __future__ import annotations

import threading
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

import api_client
import config
import worker
from modules import catalog_health


def _client(handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


class TestCheck:
    def test_an_answer_below_500_is_ok(self):
        probe = catalog_health.Probe("JPL SB Ident", "https://example.test/sb")
        result = catalog_health.check(probe, _client(lambda request: httpx.Response(400)))
        assert result["ok"] is True and result["error"] is None
        assert isinstance(result["latency_ms"], int)

    def test_a_5xx_is_down(self):
        probe = catalog_health.Probe("SkyBot", "https://example.test/skybot")
        result = catalog_health.check(probe, _client(lambda request: httpx.Response(502)))
        assert result == {"name": "SkyBot", "ok": False, "latency_ms": result["latency_ms"], "error": "HTTP 502"}

    def test_a_404_is_down(self):
        # CDS answered 404 to the Simbad TAP endpoint for weeks: the service
        # the query needs is not there, however fast the host answers.
        result = catalog_health.check(catalog_health._SIMBAD, _client(lambda request: httpx.Response(404)))
        assert result == {"name": "Simbad", "ok": False, "latency_ms": result["latency_ms"], "error": "HTTP 404"}

    def test_vizier_error_votable_is_down(self):
        body = '<VOTABLE><INFO name="QUERY_STATUS" value="ERROR">table not found</INFO></VOTABLE>'
        result = catalog_health.check(catalog_health._2MASS, _client(lambda request: httpx.Response(200, text=body)))
        assert result["ok"] is False and result["error"] == "the service reported an error"

    def test_an_html_page_is_down_whatever_its_status(self):
        # The ESA Gaia archive answered its TAP endpoints with a 200 HTML
        # maintenance page during the DR4 release (2026-11-25 to 12-02).
        page = "<!doctype html><html><title>Archive down for maintenance</title></html>"
        result = catalog_health.check(
            catalog_health._GAIA,
            _client(lambda request: httpx.Response(200, text=page, headers={"content-type": "text/html; charset=UTF-8"})),
        )
        assert result["ok"] is False and result["error"] == "HTTP 200 with an HTML page, not the service"

    def test_a_vosi_availability_saying_false_is_down(self):
        body = '<vosi:availability xmlns:vosi="x"><vosi:available>false</vosi:available></vosi:availability>'
        result = catalog_health.check(
            catalog_health._GAIA_ARI,
            _client(lambda request: httpx.Response(200, text=body, headers={"content-type": "text/xml"})),
        )
        assert result["ok"] is False and result["error"] == "the service reports itself unavailable"

    def test_a_vosi_availability_saying_true_is_ok(self):
        body = '<availability xmlns="x">\n\t<available>true</available>\n</availability>'
        result = catalog_health.check(
            catalog_health._GAIA_ARI,
            _client(lambda request: httpx.Response(200, text=body, headers={"content-type": "text/xml;charset=UTF-8"})),
        )
        assert result["ok"] is True

    def test_a_vizier_answer_without_error_is_ok(self):
        body = '<VOTABLE><INFO name="QUERY_STATUS" value="OK"/></VOTABLE>'
        assert catalog_health.check(catalog_health._2MASS, _client(lambda request: httpx.Response(200, text=body)))["ok"]

    def test_a_timeout_is_down(self):
        def handler(request):
            raise httpx.ConnectTimeout("timed out")

        result = catalog_health.check(catalog_health.Probe("Simbad", "https://example.test"), _client(handler))
        assert result == {"name": "Simbad", "ok": False, "latency_ms": None, "error": "ConnectTimeout: timed out"}


def _single_sources(monkeypatch):
    monkeypatch.setattr(config, "SIMBAD_SERVERS", ("simbad.cds.unistra.fr",))
    monkeypatch.setattr(config, "TWOMASS_SOURCES", ("vizier.cds.unistra.fr",))
    monkeypatch.setattr(config, "PANSTARRS_SOURCES", ("vizier.cds.unistra.fr",))
    monkeypatch.setattr(config, "GAIA_SOURCES", ("esa",))


class TestProbes:
    def test_without_gaia_sources_gaia_is_not_probed(self, monkeypatch):
        _single_sources(monkeypatch)
        monkeypatch.setattr(config, "GAIA_SOURCES", ())
        assert "Gaia DR3" not in [p.name for p in catalog_health.probes()]

    def test_only_the_configured_mpc_sources_are_probed(self, monkeypatch):
        _single_sources(monkeypatch)
        monkeypatch.setattr(config, "MPC_SOURCES", ("jpl",))
        names = [p.name for p in catalog_health.probes()]
        assert names == ["Simbad", "Gaia DR3", "2MASS", "Pan-STARRS", "JPL SB Ident", "JPL Horizons"]

    def test_every_configured_source_of_a_catalog_is_probed(self, monkeypatch):
        monkeypatch.setattr(config, "SIMBAD_SERVERS", ("simbad.cds.unistra.fr", "simbad.harvard.edu"))
        monkeypatch.setattr(config, "TWOMASS_SOURCES", ("vizier.cds.unistra.fr", "vizier.idia.ac.za", "gaia"))
        monkeypatch.setattr(config, "PANSTARRS_SOURCES", ("vizier.cds.unistra.fr", "gaia", "gaia"))
        monkeypatch.setattr(config, "GAIA_SOURCES", ("esa", "ari"))
        monkeypatch.setattr(config, "MPC_SOURCES", ("skybot",))
        probes = [(p.name, p.source) for p in catalog_health.probes()]
        assert probes == [
            ("Simbad", "simbad.cds.unistra.fr"), ("Simbad", "simbad.harvard.edu"),
            ("Gaia DR3", "Gaia archive"), ("Gaia DR3", "ARI Heidelberg"),
            ("2MASS", "vizier.cds.unistra.fr"), ("2MASS", "vizier.idia.ac.za"), ("2MASS", "Gaia archive"),
            ("Pan-STARRS", "vizier.cds.unistra.fr"), ("Pan-STARRS", "Gaia archive"),
            ("SkyBot", None), ("JPL Horizons", None),
        ]
        by_source = {(p.name, p.source): p for p in catalog_health.probes()}
        # The three Gaia-archive probes share one URL (sent once by check_all).
        assert len({p.url for p in catalog_health.probes() if p.source == "Gaia archive"}) == 1
        assert by_source[("Gaia DR3", "ARI Heidelberg")].url == "https://gaia.ari.uni-heidelberg.de/tap/availability"
        assert by_source[("Simbad", "simbad.harvard.edu")].url == "https://simbad.harvard.edu/simbad/sim-tap/availability"
        assert by_source[("2MASS", "vizier.idia.ac.za")].url.startswith("https://vizier.idia.ac.za/viz-bin/votable?-source=II/246/out")
        assert by_source[("Pan-STARRS", "Gaia archive")].url == catalog_health._GAIA_ARCHIVE_URL

    def test_a_simbad_server_the_matcher_ignores_is_not_probed(self, monkeypatch):
        """Otherwise the dashboard would show Simbad up via a host no frame is matched against."""
        monkeypatch.setattr(config, "SIMBAD_SERVERS", ("simbad.u-strasbg.fr", "simbad.harvard.edu"))
        assert [p.source for p in catalog_health.probes() if p.name == "Simbad"] == ["simbad.harvard.edu"]

    def test_probes_sharing_a_url_are_sent_once(self, monkeypatch):
        monkeypatch.setattr(config, "TWOMASS_SOURCES", ("gaia",))
        monkeypatch.setattr(config, "PANSTARRS_SOURCES", ("gaia",))
        monkeypatch.setattr(config, "MPC_SOURCES", ())
        urls = []

        def check(probe, client):
            urls.append(probe.url)
            return {"name": probe.name, "ok": True, "latency_ms": 1, "error": None}

        monkeypatch.setattr(catalog_health, "check", check)
        report = catalog_health.check_all()
        assert urls.count(catalog_health._GAIA_ARCHIVE_URL) == 1
        assert [r["name"] for r in report] == ["Simbad", "Gaia DR3", "2MASS", "Pan-STARRS", "JPL Horizons"]
        assert all(r["ok"] for r in report)

    def test_names_fit_the_api_contract(self, monkeypatch):
        """observatory-api: 1-40 chars of A-Z a-z 0-9 space . _ / ( ) -"""
        import re
        monkeypatch.setattr(config, "MPC_SOURCES", ("skybot", "jpl"))
        for probe in catalog_health.probes():
            assert re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9 ._/()-]{0,39}", probe.name)

    def test_check_all_returns_one_result_per_catalog(self, monkeypatch):
        monkeypatch.setattr(config, "MPC_SOURCES", ("skybot",))
        monkeypatch.setattr(
            catalog_health, "check",
            lambda probe, client: {
                "name": probe.name, "ok": probe.name != "Simbad",
                "latency_ms": 1, "error": None if probe.name != "Simbad" else "HTTP 502",
            },
        )
        results = catalog_health.check_all()
        assert [r["name"] for r in results][0] == "Simbad" and results[0]["ok"] is False
        assert [r["name"] for r in results] == list(dict.fromkeys(p.name for p in catalog_health.probes()))


def _ok(name, latency=5):
    return {"name": name, "ok": True, "latency_ms": latency, "error": None}


def _down(name, error="ConnectTimeout: timed out", latency=None):
    return {"name": name, "ok": False, "latency_ms": latency, "error": error}


class TestFold:
    _CDS = catalog_health._simbad_probe("simbad.cds.unistra.fr")
    _HARVARD = catalog_health._simbad_probe("simbad.harvard.edu")

    def test_a_catalog_is_up_while_any_source_answers(self, caplog):
        with caplog.at_level("WARNING"):
            report = catalog_health.fold([self._CDS, self._HARVARD], [_down("Simbad"), _ok("Simbad", 250)])
        assert report == [{"name": "Simbad", "ok": True, "latency_ms": 250, "error": None}]
        assert "Simbad: simbad.cds.unistra.fr down (ConnectTimeout: timed out) — served by simbad.harvard.edu" in caplog.text

    def test_the_preferred_source_answering_is_not_worth_a_warning(self, caplog):
        with caplog.at_level("WARNING"):
            report = catalog_health.fold([self._CDS, self._HARVARD], [_ok("Simbad", 40), _ok("Simbad", 250)])
        assert report[0]["latency_ms"] == 40 and caplog.text == ""

    def test_every_source_down_names_each_failure(self):
        report = catalog_health.fold(
            [self._CDS, self._HARVARD], [_down("Simbad"), _down("Simbad", "HTTP 502", latency=3020)],
        )
        assert report == [{
            "name": "Simbad", "ok": False, "latency_ms": 3020,
            "error": "simbad.cds.unistra.fr: ConnectTimeout: timed out; simbad.harvard.edu: HTTP 502",
        }]

    def test_a_single_source_catalog_passes_through(self):
        result = _down("SkyBot", "HTTP 502", latency=100)
        assert catalog_health.fold([catalog_health._SKYBOT], [result]) == [result]

    def test_catalogs_keep_their_order(self):
        probes = [self._CDS, self._HARVARD, catalog_health._GAIA, catalog_health._SKYBOT]
        results = [_down("Simbad"), _ok("Simbad"), _ok("Gaia DR3"), _ok("SkyBot")]
        assert [r["name"] for r in catalog_health.fold(probes, results)] == ["Simbad", "Gaia DR3", "SkyBot"]


class TestPostCatalogStatus:
    @pytest.mark.parametrize("status,expected", [(200, True), (404, False), (503, False)])
    async def test_status(self, status, expected):
        client = MagicMock()
        client.__aenter__ = AsyncMock(return_value=client)
        client.__aexit__ = AsyncMock(return_value=False)
        client.post = AsyncMock(return_value=httpx.Response(status, json={}))
        with patch("api_client.pipelines._make_client", return_value=client):
            assert await api_client.post_catalog_status([{"name": "Simbad", "ok": True}]) is expected
        # The periodic report leaves `waiting` out: the API keeps its state.
        client.post.assert_awaited_once_with("/pipelines/catalogs", json={"catalogs": [{"name": "Simbad", "ok": True}]})

    async def test_a_wait_is_sent_and_cleared_explicitly(self):
        client = MagicMock()
        client.__aenter__ = AsyncMock(return_value=client)
        client.__aexit__ = AsyncMock(return_value=False)
        client.post = AsyncMock(return_value=httpx.Response(200, json={}))
        with patch("api_client.pipelines._make_client", return_value=client):
            await api_client.post_catalog_status([{"name": "Gaia DR3", "ok": False}], waiting={"reason": "catalogs"})
            await api_client.post_catalog_status([{"name": "Gaia DR3", "ok": True}], waiting=None)
        assert [c.kwargs["json"]["waiting"] for c in client.post.await_args_list] == [{"reason": "catalogs"}, None]

    async def test_a_transport_error_is_false(self):
        client = MagicMock()
        client.__aenter__ = AsyncMock(side_effect=httpx.ConnectError("down"))
        client.__aexit__ = AsyncMock(return_value=False)
        with patch("api_client.pipelines._make_client", return_value=client):
            assert await api_client.post_catalog_status([]) is False


class TestAnswers:
    REPORT = [
        {"name": "Gaia DR3", "ok": False},
        {"name": "SkyBot", "ok": False},
        {"name": "JPL SB Ident", "ok": True},
    ]

    def test_a_catalog_is_its_own_report_line(self):
        assert catalog_health.answers("Gaia DR3", self.REPORT) is False

    def test_mpc_answers_while_one_of_its_sources_does(self):
        assert catalog_health.answers("MPC", self.REPORT) is True
        assert catalog_health.answers("MPC", self.REPORT[:2]) is False

    def test_a_catalog_the_report_does_not_cover_counts_as_answering(self):
        assert catalog_health.answers("2MASS", self.REPORT) is True


class TestReporter:
    def test_disabled_at_zero(self, monkeypatch):
        monkeypatch.setattr(config, "CATALOG_HEALTH_INTERVAL_SEC", 0.0)
        assert worker._start_catalog_health_reporter() is None

    def test_checks_and_reports_until_stopped(self, monkeypatch):
        reported = threading.Event()
        results = [{"name": "Simbad", "ok": False, "latency_ms": None, "error": "x"}]
        monkeypatch.setattr(catalog_health, "check_all", lambda: results)
        post = AsyncMock(side_effect=lambda catalogs, **kw: reported.set() or True)
        monkeypatch.setattr(worker.api_client, "post_catalog_status", post)
        monkeypatch.setattr(config, "CATALOG_HEALTH_INTERVAL_SEC", 3600.0)

        reporter = worker._start_catalog_health_reporter()
        assert reporter is not None
        try:
            assert reported.wait(5)
        finally:
            reporter.stop()
        reporter._thread.join(5)
        assert not reporter._thread.is_alive()
        # The first report after a start clears a wait left by the previous run.
        post.assert_awaited_once_with(results, waiting=None)

    def test_a_failing_check_does_not_kill_the_thread(self, monkeypatch):
        calls = []
        done = threading.Event()

        def check_all():
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("boom")
            done.set()
            return []

        monkeypatch.setattr(catalog_health, "check_all", check_all)
        monkeypatch.setattr(worker.api_client, "post_catalog_status", AsyncMock(return_value=True))
        reporter = worker._CatalogHealthReporter(0.01)
        reporter.start()
        try:
            assert done.wait(5)
        finally:
            reporter.stop()
        reporter._thread.join(5)
