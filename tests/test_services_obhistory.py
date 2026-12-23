"""Test the obhistory service."""

from datetime import date
from types import SimpleNamespace

import psycopg
import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from iemws import main
from iemws.services import obhistory


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (psycopg.OperationalError("database unavailable"), 503),
        (
            OperationalError("SELECT", {}, Exception("database unavailable")),
            503,
        ),
        (RuntimeError("network service unavailable"), 500),
    ],
)
def test_network_loading_failure_is_not_404(monkeypatch, error, status):
    """Network metadata failures must reach the server error handlers."""

    def fail_network(*args, **kwargs):
        raise error

    monkeypatch.setattr(obhistory, "NetworkTable", fail_network)
    monkeypatch.setattr(main, "_write_telemetry_from_request", lambda *a: None)
    with TestClient(main.app, raise_server_exceptions=False) as client:
        response = client.get(
            "/obhistory.json?station=AMW&network=IA_ASOS&date=2000-01-01"
        )
    assert response.status_code == status


def test_nstl(client: TestClient):
    """Test that NSTL works."""
    resp = client.get(
        "/obhistory.json?station=NSTL11&network=NSTLFLUX&date=2000-01-01"
    )
    assert resp.status_code == 404
    assert resp.json()["detail"] == "No data found for request"


def test_cocorahs(client: TestClient):
    """Test that cocorahs returns something."""
    req = client.get(
        "/obhistory.json?station=IA-PK-97&network=IA_COCORAHS&date=2007-01-01"
    )
    assert req.status_code == 200


@pytest.mark.parametrize(
    ("network", "stations"), [("AI", {}), ("IA_ASOS", {"OTHER": {}})]
)
def test_404(client: TestClient, monkeypatch, network, stations):
    """Test that missing network or station metadata generates a 404."""
    monkeypatch.setattr(
        obhistory,
        "NetworkTable",
        lambda *args, **kwargs: SimpleNamespace(sts=stations),
    )
    req = client.get(
        "/obhistory.json",
        params={"station": "AMW", "network": network, "date": "2000-01-01"},
    )
    assert req.status_code == 404
    assert req.json()["detail"] == "Station + Network unknown to the IEM."


def test_asos_archive(client: TestClient):
    """Test that this works"""
    req = client.get(
        "/obhistory.json?station=AMW&network=IA_ASOS&date=2000-01-01"
    )
    assert req.status_code == 200


def test_isusm_archive(client: TestClient):
    """Test that this works"""
    resp = client.get(
        "/obhistory.json?station=BOOI4&network=ISUSM&date=2024-07-21"
    )
    assert resp.json()["data"]


def test_rwis_archive(client: TestClient):
    """Test that works"""
    req = client.get(
        "/obhistory.json?station=RAMI4&network=IA_RWIS&date=2000-01-01"
    )
    assert req.status_code == 200


def test_today(client: TestClient):
    """Test a request for today's data."""
    req = client.get(
        f"/obhistory.json?date={date.today():%Y-%m-%d}&station=AMW&network=AI"
    )
    assert req.status_code == 200


def test_basic(client: TestClient):
    """Test that we can walk."""
    req = client.get("/obhistory.json")
    res = req.json()
    assert res is not None


def test_dcp_alldata(client: TestClient):
    """Test a query that should hit alldata."""
    req = client.get(
        "/obhistory.json",
        params={"network": "IA_DCP", "station": "DNKI4", "date": "2023-11-10"},
    )
    res = req.json()
    assert res["data"]


def test_dcp(client: TestClient):
    """Test a DCP station request."""
    req = client.get(
        "/obhistory.json",
        params={"network": "IA_DCP", "station": "DNKI4", "date": "2020-08-08"},
    )
    res = req.json()
    assert not res["data"]


def test_uscrn_has_data(client: TestClient):
    """Test USCRN request for historical data."""
    req = client.get(
        "/obhistory.json",
        params={
            "network": "USCRN",
            "station": "96404",
            "date": "2020-08-08",
            "full": True,
        },
    )
    res = req.json()
    assert len(res["data"]) == 252
    assert "vsby" in res["data"][0]


def test_uscrn_has_nodata(client: TestClient):
    """Test USCRN request for historical data."""
    req = client.get(
        "/obhistory.json",
        params={"network": "USCRN", "station": "96404", "date": "2020-08-01"},
    )
    res = req.json()
    assert len(res["data"]) == 0


def test_snet_has_nodata(client: TestClient):
    """Test SNET request for historical data."""
    req = client.get(
        "/obhistory.json",
        params={"network": "KELO", "station": "SRMS2", "date": "2020-08-01"},
    )
    res = req.json()
    assert len(res["data"]) == 0


def test_scan(client: TestClient):
    """Test SCAN request."""
    req = client.get(
        "/obhistory.json",
        params={"network": "SCAN", "station": "S2031", "date": "2020-08-08"},
    )
    assert req.status_code == 200
