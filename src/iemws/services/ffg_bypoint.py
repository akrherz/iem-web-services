"""Flash Flood Guidance by point.

The IEM caches the grib file source of Flash Flood Guidance issued by the
NWS River Forecast Centers.  If you do not provide a valid timestamp, it will
assume you want the latest forecast.  If you provide a valid timestamp, the
service will look for the nearest forecast made within the past 24 hours of
the provided time.
"""

import threading
from concurrent.futures import ProcessPoolExecutor, TimeoutError
from concurrent.futures.process import BrokenProcessPool
from datetime import datetime, timedelta
from multiprocessing import get_context
from typing import Annotated

import numpy as np
import pygrib
import pyproj
from fastapi import APIRouter, HTTPException, Query
from pyiem.reference import ISO8601
from pyiem.util import archive_fetch, utc

router = APIRouter()
# Children are recycled often so leaked pygrib memory is returned to the OS
MAX_TASKS_PER_CHILD = 25
CHILD_TIMEOUT = 30
_POOL: ProcessPoolExecutor | None = None
_POOL_LOCK = threading.Lock()


def locate_gribfile(valid: datetime) -> tuple[datetime | None, str | None]:
    """Figure out which file we have for this valid timestamp."""
    # Rectify to six hourly
    valid = valid.replace(hour=valid.hour - valid.hour % 6)
    for hr in range(0, 25, 6):
        lvalid = valid - timedelta(hours=hr)
        ppath = lvalid.strftime("%Y/%m/%d/model/ffg/5kmffg_%Y%m%d%H.grib2")
        with archive_fetch(ppath, method="HEAD") as testfn:
            if testfn == "":
                return lvalid, ppath
    return None, None


def _read_point(gribfn: str, lon: float, lat: float) -> dict:
    """Read the grib file, runs in a short-lived child process.

    pygrib leaks memory, so this isolates it from the long running server.
    Returns plain data only, errors are returned as an ``error`` tuple of
    (status_code, detail) as exceptions do not pickle well.
    """
    res = {"ffg": []}
    idxx, idxy = None, None
    with pygrib.open(gribfn) as grbs:  # type: ignore
        for grb in grbs:
            if idxx is None:
                proj = pyproj.Proj(grb.projparams)
                lat1 = grb["latitudeOfFirstGridPointInDegrees"]
                lon1 = grb["longitudeOfFirstGridPointInDegrees"]
                llcrnrx, llcrnry = proj(lon1, lat1)
                dx = grb["DxInMetres"]
                dy = grb["DyInMetres"]
                x, y = proj(lon, lat)
                idxx = int((x - llcrnrx) / dx)
                idxy = int((y - llcrnry) / dy)
                res["gridx"] = idxx
                res["gridy"] = idxy
                # Ensure grid values are within bounds
                if (
                    idxx < 0
                    or idxy < 0
                    or idxx >= grb["Ni"]
                    or idxy >= grb["Nj"]
                ):
                    return {
                        "error": (
                            404,
                            "lon/lat is outside of the domain bounds",
                        )
                    }

            val = grb.values[idxy, idxx]
            if np.ma.is_masked(val) or np.isnan(val):
                val = None
            else:
                val = float(val)
            hr = int(grb["stepRange"].split("-")[1])
            res["ffg"].append(
                {"stepRange": grb["stepRange"], "hour": hr, "ffg_mm": val}
            )
    return res


def _get_pool() -> ProcessPoolExecutor:
    """Lazily create the pool, per process, so it is not forked."""
    global _POOL  # noqa: PLW0603
    with _POOL_LOCK:
        if _POOL is None:
            _POOL = ProcessPoolExecutor(
                max_workers=1,
                mp_context=get_context("spawn"),
                max_tasks_per_child=MAX_TASKS_PER_CHILD,
            )
        return _POOL


def _discard_pool(pool: ProcessPoolExecutor, kill: bool) -> None:
    """Drop a stuck or broken pool so the next request gets a fresh one.

    Queued futures are cancelled and, when ``kill``, the child processes are
    terminated so nothing is left reading files that are about to be released.
    """
    global _POOL  # noqa: PLW0603
    with _POOL_LOCK:
        if _POOL is pool:
            _POOL = None
    procs = list((getattr(pool, "_processes", None) or {}).values())
    pool.shutdown(wait=False, cancel_futures=True)
    if kill:
        for proc in procs:
            proc.terminate()
        for proc in procs:
            proc.join(5)


def handler(valid: datetime, lon: float, lat: float):
    """Handle the request, return dict"""
    lvalid, ppath = locate_gribfile(valid)
    if lvalid is None or ppath is None:
        raise HTTPException(
            status_code=404,
            detail="unable to find grib file to use for valid time",
        )
    with archive_fetch(ppath) as gribfn:
        pool = _get_pool()
        future = pool.submit(_read_point, gribfn, lon, lat)
        try:
            res = future.result(timeout=CHILD_TIMEOUT)
        except TimeoutError as exp:
            # Cancel only works for queued work, a running reader must be
            # killed before gribfn is released.
            if not future.cancel():
                _discard_pool(pool, kill=True)
            raise HTTPException(
                status_code=503, detail="grib reader unavailable"
            ) from exp
        except BrokenProcessPool as exp:
            _discard_pool(pool, kill=True)
            raise HTTPException(
                status_code=503, detail="grib reader unavailable"
            ) from exp
    if "error" in res:
        raise HTTPException(
            status_code=res["error"][0], detail=res["error"][1]
        )
    res["forecast_initial_time"] = lvalid.strftime(ISO8601)
    res["grib_source"] = (
        f"https://mesonet.agron.iastate.edu/archive/data/{ppath}"
    )
    return res


@router.get(
    "/ffg_bypoint.json",
    description=__doc__,
    tags=[
        "nws",
    ],
)
def ffg_bypoint_service(
    lon: Annotated[
        float, Query(ge=-140, le=-60, description="Longitude degree E")
    ],
    lat: Annotated[
        float, Query(ge=10, le=80, description="Latitude degrees N")
    ],
    valid: Annotated[datetime | None, Query(description="Date Time")] = None,
):
    """Replaced above."""
    if valid is None:
        valid = utc()
    return handler(valid, lon, lat)
