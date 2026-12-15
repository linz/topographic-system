from pathlib import Path

import geopandas as gpd
import pytest
from data_prep.ice_contour import NZGD2000, run
from shapely.geometry import Polygon


@pytest.fixture()
def result(tmp_path: Path):
    poly1 = Polygon([(0, 0), (2, 0), (2, 2), (0, 2)])
    poly2 = Polygon([(1, 1), (3, 1), (3, 3), (1, 3)])

    contour_gdf = gpd.GeoDataFrame(
        {
            "id": [1],
            "type": ["index"],
            "subtype": ["depression"],
            "elevation": [100],
            "metadata": [None],
            "geometry": [poly1],
        },
        crs=NZGD2000,
    )

    landcover_gdf = gpd.GeoDataFrame(
        {
            "id": [10],
            "type": ["ice"],
            "created_at": ["2025-01-02"],
            "updated_at": ["2025-06-15"],
            "geometry": [poly2],
        },
        crs=NZGD2000,
    )

    contour_path = tmp_path / "contour.parquet"
    landcover_path = tmp_path / "landcover.parquet"
    output_path = tmp_path / "output.parquet"

    contour_gdf.to_parquet(contour_path)
    landcover_gdf.to_parquet(landcover_path)

    run(contour_path, landcover_path, output_path)

    return gpd.read_parquet(output_path)


def test_geometry_is_intersection(result):
    expected = Polygon([(1, 1), (2, 1), (2, 2), (1, 2)])
    assert result.iloc[0].geometry.equals(expected)


def test_updated_at_takes_landcover(result):
    assert result.iloc[0]["updated_at"] == "2025-06-15"


def test_type_and_subtype_take_contour(result):
    assert result.iloc[0]["type"] == "index"
    assert result.iloc[0]["subtype"] == "depression"


def test_output_has_no_legacy_columns(result):
    assert not {"definition", "designation", "formation"} & set(result.columns)
