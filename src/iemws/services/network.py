"""IEM Station Metadata for One Network.

The IEM organizes stations into networks.  This service returns station
metadata for a given network. Optionally filter by station identifier,
for example ``/network/USCRN.geojson?station=96404``. A station outside
the requested network returns HTTP 404.

Changelog
=========

- **2026-12-27** Added the optional ``station`` query parameter.
- **2026-10-27** The response model was changed slightly to reflect updated
  ``sigstage`` values provided by upstream NWPS metadata.

"""

from typing import Annotated

import geopandas as gpd
from fastapi import APIRouter, HTTPException, Path, Query
from pyiem.database import sql_helper

from ..models import SupportedFormats
from ..models.network import NetworkSchema
from ..util import cache_control, deliver_df, get_sqlalchemy_conn

router = APIRouter()


def handler(network_id, station: str | None = None):
    """Fetch metadata for the network, optionally limited to one station."""
    station_filter = "AND t.id = :station" if station is not None else ""
    if network_id == "ASOS1MIN":
        query = """
        SELECT t.*, ST_X(geom) as longitude, ST_Y(geom) as latitude
        from stations t JOIN station_attributes a
        ON (t.iemid = a.iemid) WHERE t.network ~* 'ASOS' and
        a.attr = 'HAS1MIN' {station_filter} ORDER by t.id ASC
        """
    else:
        query = """
        SELECT t.*, ST_X(geom) as longitude, ST_Y(geom) as latitude
        from stations t where t.network = :network {station_filter}
        ORDER by t.name ASC
        """
    with get_sqlalchemy_conn("mesosite") as pgconn:
        df = gpd.read_postgis(
            sql_helper(query, station_filter=station_filter),
            pgconn,
            params={"network": network_id, "station": station},
            geom_col="geom",
            index_col=None,
        )  # type: ignore
    if df.empty:
        raise HTTPException(
            status_code=404,
            detail=(
                "No matching station found in provided network."
                if station is not None
                else "No stations found for provided network."
            ),
        )
    # Hackaround downstream issues
    df["archive_begin"] = df["archive_begin"].astype("datetime64[ns]")
    df["archive_end"] = df["archive_end"].astype("datetime64[ns]")
    return df


@router.get(
    "/network/{network_id}.{fmt}",
    description=__doc__,
    tags=[
        "iem",
    ],
    response_model=NetworkSchema,
)
@cache_control(600)
def service(
    fmt: SupportedFormats,
    network_id: str = Path(..., description="IEM Network Identifier."),
    station: Annotated[
        str | None,
        Query(
            description="IEM Station Identifier.", min_length=1, max_length=64
        ),
    ] = None,
):
    """Unused docstring."""
    df = handler(network_id, station)
    return deliver_df(df, fmt)
