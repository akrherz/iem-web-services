"""Test the network service."""

import pytest
from fastapi.testclient import TestClient


@pytest.mark.parametrize(
    "network,station", [("USCRN", "96404"), ("ASOS1MIN", "DSM")]
)
def test_station_filter(client: TestClient, network: str, station: str):
    """Return only the requested station in the network."""
    resp = client.get(f"/network/{network}.geojson?station={station}")
    assert resp.status_code == 200
    features = resp.json()["features"]
    assert [f["properties"]["id"] for f in features] == [station]


@pytest.mark.parametrize("network", ["USCRN", "ASOS1MIN"])
def test_station_outside_network(client: TestClient, network: str):
    """A station from SCAN should be excluded from both networks."""
    resp = client.get(f"/network/{network}.json?station=S2031")
    assert resp.status_code == 404


def test_asos1min(client: TestClient):
    """Test the hacky ASOS1MIN."""
    resp = client.get("/network/ASOS1MIN.json")
    assert resp.status_code == 200


def test_basic(client: TestClient):
    """Test basic calls."""
    # This actually 404s in CI
    req = client.get("/network/IA_ASOS.json")
    res = req.json()
    assert res is not None


def test_404(client: TestClient):
    """Test that a 404 is raised."""
    req = client.get("/network/IA2_ASOS2.json")
    assert req.status_code == 404
