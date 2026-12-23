"""Tests for shared utilities."""

import asyncio
import json
import logging

import geopandas as gpd
import pandas as pd
import psycopg
import pytest
from shapely.geometry import LineString, Point
from sqlalchemy.exc import OperationalError

from iemws import util


def test_deliver_geojson_without_gdal_writer(monkeypatch):
    """Preserve GeoJSON fields without the leaking GDAL writer."""
    df = gpd.GeoDataFrame(
        {
            "value": [1.5, None],
            "valid": pd.to_datetime(["2026-01-01", "2026-01-02"]),
            "geom": [Point(-93, 42), None],
        },
        index=pd.Index(["A", "B"], name="station"),
        geometry="geom",
    )

    def reject_writer(*args, **kwargs):
        raise AssertionError("GeoJSON must not use the GDAL writer")

    monkeypatch.setattr(gpd.GeoDataFrame, "to_file", reject_writer)
    response = util.deliver_df(df, "geojson")
    result = json.loads(response.body)
    assert response.media_type == "application/geo+json"
    assert result["type"] == "FeatureCollection"
    assert result["name"].startswith("pyogrio_")
    assert result["crs"]["properties"]["name"] == (
        "urn:ogc:def:crs:OGC:1.3:CRS84"
    )
    assert result["features"] == [
        {
            "type": "Feature",
            "properties": {
                "station": "A",
                "value": 1.5,
                "valid": "2026-01-01T00:00:00Z",
            },
            "geometry": {"type": "Point", "coordinates": [-93.0, 42.0]},
        },
        {
            "type": "Feature",
            "properties": {
                "station": "B",
                "value": None,
                "valid": "2026-01-02T00:00:00Z",
            },
            "geometry": None,
        },
    ]


def test_deliver_geojson_unnamed_index():
    """Do not add an unnamed integer index to feature properties."""
    df = gpd.GeoDataFrame({"value": [1]}, geometry=[Point(1, 2)], index=[5])
    result = json.loads(util.deliver_df(df, "geojson").body)
    assert result["features"][0]["properties"] == {"value": 1}


def test_deliver_geojson_nonfinite_and_empty_geometry():
    """Keep GDAL's treatment of infinite values and empty geometries."""
    df = gpd.GeoDataFrame(
        {"value": [float("inf"), float("nan")]},
        geometry=[LineString(), Point()],
    )
    with pytest.warns(RuntimeWarning, match="Infinity value"):
        response = util.deliver_df(df, "geojson")
    features = json.loads(response.body)["features"]
    assert features[0]["properties"] == {}
    assert features[0]["geometry"] == {
        "type": "LineString",
        "coordinates": [],
    }
    assert features[1]["properties"] == {"value": None}
    assert features[1]["geometry"] is None


def test_async_pools_are_scoped_to_event_loop(monkeypatch):
    """Keep pools registered until their owning event loop closes them."""

    class FakePool:
        def __init__(self):
            self.closed = False

        async def open(self):
            pass

        async def close(self):
            self.closed = True

    monkeypatch.setattr(
        util, "AsyncConnectionPool", lambda *args, **kwargs: FakePool()
    )
    first_loop = asyncio.new_event_loop()
    second_loop = asyncio.new_event_loop()
    try:
        first_pool = first_loop.run_until_complete(
            util._get_async_pool("iem", False)
        )
        second_pool = second_loop.run_until_complete(
            util._get_async_pool("iem", False)
        )

        assert first_pool is not second_pool

        second_loop.run_until_complete(util.close_async_pools())

        assert second_pool.closed
        assert not first_pool.closed
        assert util._ASYNC_POOLS[("iem", False, first_loop)] is first_pool

        first_loop.run_until_complete(util.close_async_pools())
        assert first_pool.closed
    finally:
        first_loop.close()
        second_loop.close()


def test_log_database_failure_includes_database_name(caplog, monkeypatch):
    """Include the database name from the failed connection in the log."""
    monkeypatch.setattr(util, "_DBFAIL_LAST_LOGGED", None)

    class FakeEngine:
        def dispose(self):
            pass

    monkeypatch.setattr(
        util.engine, "create_engine", lambda *args, **kwargs: FakeEngine()
    )
    with pytest.raises(OperationalError) as excinfo:
        with util.get_sqlalchemy_conn("iem"):
            raise OperationalError(
                "query",
                {},
                psycopg.OperationalError("connection timeout expired"),
            )

    with caplog.at_level(logging.ERROR, logger="iemws"):
        assert util.log_database_failure(excinfo.value)

    assert "Database iem unavailable" in caplog.text
    assert "connection timeout expired" in caplog.text
