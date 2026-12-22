import json
import os
from datetime import UTC, datetime

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
from shapely.geometry import LineString, MultiLineString, Point, Polygon
from shapely.geometry.base import BaseGeometry
from shapely.wkt import loads

from . import export_paths, fixups
from .assets import fid_lifecycle, transform
from .assets.extract.export import write_export
from .assets.transform import apply_fixups
from .config import Release, Theme, ThemeDataset
from .fixups import (
    CARTO_TEXT_COLOUR,
    CARTO_TEXT_FONT,
    CARTO_TEXT_STYLE,
    _drop_listed_empty,
    _generate_grid_features,
    carto_text_multiline_alignment,
    carto_text_split_zig_zag,
    carto_text_styling,
    contour_type,
    drop_degenerate_fences,
    drop_empty_residential_areas,
    fish_farm_species,
    gate_closed_status,
    generate_dms_grid_features,
    generate_nztm_grid_features,
    generate_sea_polygon,
    promote_to_multi,
    split_bay_inlet_gorge_valley,
)


def _gdf() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame({"name": ["Broken", "OK"]}, geometry=[Point(0, 0), Point(1, 1)], crs="EPSG:4326")


def _td(fixups_cfg: list[dict], name: str = "t") -> ThemeDataset:
    return ThemeDataset.model_validate(
        {"name": name, "source": "kart@data.koordinates.com:linz/x-topo-150k", "fixups": fixups_cfg}
    )


def test_split_bay_inlet_gorge_valley():
    """bay_inlet -> inlet when the name says so, else bay; gorge_valley -> valley, else gorge.
    Other types and a null name are left untouched."""
    gdf = gpd.GeoDataFrame(
        {
            "type": ["bay_inlet", "bay_inlet", "gorge_valley", "gorge_valley", "beach", "bay_inlet"],
            "name": ["Milford Inlet", "Golden Bay", "Manawatu Gorge", "Hutt Valley", "Long Beach", None],
        },
        geometry=[Point(i, i) for i in range(6)],
        crs="EPSG:4167",
    )
    out = split_bay_inlet_gorge_valley(gdf, _td([], name="geographic_name"), 66)
    assert out["type"].tolist() == ["inlet", "bay", "gorge", "valley", "beach", "bay"]


def test_promote_to_multi():
    """Single-part geometries are wrapped in their multi type; multi-part and null are untouched."""
    already_multi = MultiLineString([[(0, 0), (1, 1)], [(2, 2), (3, 3)]])
    gdf = gpd.GeoDataFrame(
        geometry=[LineString([(0, 0), (1, 1)]), Point(0, 0), already_multi, None],
        crs="EPSG:2193",
    )
    out = promote_to_multi(gdf, _td([], name="linz_carto_text"), 66)
    assert out.geom_type[:3].tolist() == ["MultiLineString", "MultiPoint", "MultiLineString"]
    assert out.geometry[0].geoms[0].equals(LineString([(0, 0), (1, 1)]))
    assert out.geometry[2].equals(already_multi)
    assert out.geometry[3] is None


def test_carto_text_split_zig_zag():
    """A multiline label's zig-zag baseline is split into one part per line; anything else is untouched."""
    zig_zag = LineString([(0, 10), (100, 10), (0, 0), (80, 0)])
    backwards_pair = LineString([(0, 10), (100, 10), (100, 0), (0, 0)])
    three_points = LineString([(0, 10), (100, 10), (0, 0)])
    gdf = gpd.GeoDataFrame(
        {"text_string": ["Woolshed\nFlat", "Woolshed Flat", "Woolshed\nFlat", "Woolshed\nFlat", None]},
        geometry=[zig_zag, zig_zag, backwards_pair, three_points, zig_zag],
        crs="EPSG:2193",
    )
    out = carto_text_split_zig_zag(gdf, _td([], name="linz_carto_text"), 66)
    assert out.geometry[0].equals(MultiLineString([[(0, 10), (100, 10)], [(0, 0), (80, 0)]]))
    assert out.geometry[1].equals(zig_zag)
    assert out.geometry[2].equals(backwards_pair)
    assert out.geometry[3].equals(three_points)
    assert out.geometry[4].equals(zig_zag)


def test_carto_text_multiline_alignment():
    """Split multiline labels lose their stretch and are anchored by text_placement; others keep their styling."""
    two_parts = MultiLineString([[(0, 10), (100, 10)], [(0, 0), (100, 0)]])
    zig_zag = LineString([(0, 10), (100, 10), (0, 0), (100, 0)])
    gdf = gpd.GeoDataFrame(
        {
            "text_placement": [1, 35, 37, 5, 99, 35, 35, 35],
            "char_place": ["StretchWordSpacingToFit"] * 8,
            "label_anchor": [pd.NA] * 7 + [0.25],
            "text_anchor": [pd.NA] * 7 + ["start"],
        },
        geometry=[two_parts] * 5 + [MultiLineString([[(0, 0), (100, 0)]]), zig_zag, LineString([(0, 0), (100, 0)])],
        crs="EPSG:2193",
    )
    out = carto_text_multiline_alignment(gdf, _td([], name="linz_carto_text"), 66)

    # left, centre, right, centre-on-start, unknown code -> centre
    assert out["label_anchor"].tolist()[:5] == [0.0, 0.5, 1.0, 0.0, 0.5]
    assert out["text_anchor"].tolist()[:5] == ["start", "center", "end", "center", "center"]
    assert out["char_place"][:5].isna().all()
    # one-part, unsplit zig-zag and single-line labels keep what carto_text_styling gave them
    assert (out["char_place"][5:] == "StretchWordSpacingToFit").all()
    assert out["label_anchor"][5:7].isna().all()
    assert out["text_anchor"][5:7].isna().all()
    assert out["label_anchor"][7] == 0.25
    assert out["text_anchor"][7] == "start"


def test_fish_farm_species():
    """`species` wins where populated; otherwise the value that landed in `subtype` (from the
    raw `type` column) fills it in. `subtype` always ends up null."""
    gdf = gpd.GeoDataFrame(
        {
            "species": ["mussels", None, None],
            "subtype": [None, "salmon", None],
        },
        geometry=[Point(i, i) for i in range(3)],
        crs="EPSG:4167",
    )
    out = fish_farm_species(gdf, _td([], name="nz_fish_farm_polygons_topo_150k"), 66)
    assert out["species"].isna().tolist() == [False, False, True]
    assert out["species"].tolist()[:2] == ["mussels", "salmon"]
    assert out["subtype"].isna().all()


def test_gate_closed_status():
    """A `closed` gate isn't a valid structure_subtype - it moves to `status`, and `subtype` is
    nulled. Other subtypes (e.g. `locked`) and an existing status are left untouched."""
    gdf = gpd.GeoDataFrame(
        {
            "subtype": ["closed", "locked", None],
            "status": [None, None, "dangerous"],
        },
        geometry=[Point(i, i) for i in range(3)],
        crs="EPSG:4167",
    )
    out = gate_closed_status(gdf, _td([], name="nz_gate_points_topo_150k"), 66)
    assert out["subtype"].isna().tolist() == [True, False, True]
    assert out["subtype"].tolist()[1] == "locked"
    assert out["status"].isna().tolist() == [False, True, False]
    assert out["status"].tolist()[0] == "closed"
    assert out["status"].tolist()[2] == "dangerous"


def _contour_gdf(rows: list[tuple]) -> gpd.GeoDataFrame:
    """Contours as `(elevation, designated, nat_form)` rows."""
    elevation, designated, nat_form = zip(*rows, strict=True)
    return gpd.GeoDataFrame(
        {
            "elevation": pd.array(elevation, dtype="Int32"),
            "designated": pd.array(designated, dtype="string"),
            "nat_form": pd.array(nat_form, dtype="string"),
        },
        geometry=[LineString([(i, 0), (i, 1)]) for i in range(len(rows))],
        crs="EPSG:4167",
    )


def test_contour_type_sets_type_and_subtype_by_precedence():
    """supplementary, then index (every 100 m, 0 m included), then intermediate. Every depression
    gets `subtype = depression`."""
    gdf = _contour_gdf(
        [
            (120, None, None),
            (200, None, None),
            (0, None, None),
            (130, "supplementary", None),
            (580, None, "depression"),
            (150, "supplementary", "depression"),
            (300, None, "depression"),
            (-100, None, "depression"),
        ]
    )
    out = contour_type(gdf, _td([], name="nz_contours_topo_150k"), 66)
    assert out["type"].tolist() == [
        "intermediate",
        "index",
        "index",
        "supplementary",
        "intermediate",
        "supplementary",
        "index",
        "index",
    ]
    assert out["subtype"].fillna("-").tolist() == [
        "-",
        "-",
        "-",
        "-",
        "depression",
        "depression",
        "depression",
        "depression",
    ]
    assert "designated" not in out.columns
    assert "nat_form" not in out.columns


@pytest.mark.parametrize(
    ("column", "row"),
    [("designated", (130, "depression", None)), ("nat_form", (580, None, "hill"))],
)
def test_contour_type_fails_on_unexpected_source_values(column, row):
    """A source value the rule doesn't know fails the import rather than becoming `intermediate`."""
    with pytest.raises(ValueError, match=column):
        contour_type(_contour_gdf([row]), _td([], name="nz_contours_topo_150k"), 66)


def test_contour_config_corrects_elevation_before_contour_type():
    """The 570 m source error on t50_fid 1023115 is corrected to 580 m, and only that contour."""
    from .config import load_config
    from .corrections import apply_corrections

    theme = load_config("contour")
    td = next(d for d in theme.datasets if d.name == "nz_contours_topo_150k")
    gdf = _contour_gdf([(570, None, "depression"), (570, None, None)])
    gdf["t50_fid"] = pd.array([1023115, 1], dtype="Int32")
    out = contour_type(apply_corrections(gdf, td), td, 66)
    assert out["elevation"].tolist() == [580, 570]
    assert out["type"].tolist() == ["intermediate", "intermediate"]
    assert out["subtype"].fillna("-").tolist() == ["depression", "-"]


def test_contour_config_runs_contour_type_on_every_dataset():
    from .config import load_config

    theme = load_config("contour")
    assert theme.datasets
    assert all([f.fn for f in d.fixups] == ["contour_type"] for d in theme.datasets)


def test_apply_fixups_runs_for_matching_release(monkeypatch):
    def fix(gdf, td, release_id):
        gdf = gdf.copy()
        gdf.loc[gdf["name"] == "Broken", "name"] = f"Fixed-{release_id}"
        return gdf

    monkeypatch.setitem(fixups.FIXUPS, "fix", fix)
    out = apply_fixups(_gdf(), _td([{"fn": "fix", "releases": [64]}]), 64)
    assert out["name"].tolist() == ["Fixed-64", "OK"]


def test_apply_fixups_skips_non_matching_release(monkeypatch):
    def fix(gdf, td, release_id):
        raise AssertionError("fixup must not run for a non-listed release")

    monkeypatch.setitem(fixups.FIXUPS, "fix", fix)
    out = apply_fixups(_gdf(), _td([{"fn": "fix", "releases": [64]}]), 65)
    assert out["name"].tolist() == ["Broken", "OK"]


def test_apply_fixups_applies_to_all_releases_when_unset(monkeypatch):
    seen: list[int] = []

    def fix(gdf, td, release_id):
        seen.append(release_id)
        return gdf

    monkeypatch.setitem(fixups.FIXUPS, "fix", fix)
    apply_fixups(_gdf(), _td([{"fn": "fix"}]), 99)
    assert seen == [99]


LINE_EMPTY = loads("LINESTRING EMPTY")
LINE_REAL = LineString([(174.0, -41.0), (174.1, -41.1)])
POLY_EMPTY = loads("POLYGON EMPTY")
POLY_REAL = Polygon([(175.0, -39.0), (175.1, -39.0), (175.1, -39.1), (175.0, -39.0)])
DEGENERATE_FENCE_FIDS = [7640059, 7640098, 7704786, 7704787]
FENCES = "nz_fence_centrelines"
RESIDENTIAL = "nz_residential_area_polygons"

DS = "ds"
LISTED = {1, 2}


def _fid_gdf(rows: list[tuple[float, BaseGeometry | None]]) -> gpd.GeoDataFrame:
    """A (t50_fid, geometry) frame, the only two columns the drop fixups look at.

    A `None` geometry is a case under test (it fails the FlatGeobuf write like an empty one does).
    An object array rather than a plain list because that is how geopandas holds missing geometry,
    and the only geometry-sequence form the stubs admit a `None` into.
    """
    return gpd.GeoDataFrame(
        {"t50_fid": [fid for fid, _ in rows]},
        geometry=np.array([geom for _, geom in rows], dtype=object),
        crs="EPSG:4167",
    )


@pytest.mark.parametrize(
    "rows, survivors",
    [
        # The gate: a listed fid repaired upstream is kept rather than dropped by a stale list.
        ([(1, LINE_REAL), (9, LINE_REAL)], [1, 9]),
        # Deliberately narrow: an unlisted empty geometry is left to fail loudly at the
        # FlatGeobuf write rather than being silently swallowed here.
        ([(9, LINE_EMPTY), (8, LINE_REAL)], [9, 8]),
        # The plain drop path, on one listed fid, is `test_drop_listed_empty_drops_every_missing_form`.
        ([(1, LINE_EMPTY), (2, LINE_EMPTY), (9, LINE_REAL)], [9]),
        ([(8, LINE_REAL), (9, LINE_REAL)], [8, 9]),
    ],
    ids=[
        "listed-but-repaired-kept",
        "unlisted-empty-kept",
        "every-listed-dropped",
        "nothing-listed-is-a-noop",
    ],
)
def test_drop_listed_empty(rows, survivors):
    out = _drop_listed_empty(_fid_gdf(rows), _td([], DS), DS, LISTED)
    assert out["t50_fid"].tolist() == survivors
    # theme.py concatenates with ignore_index, but a gappy index would still surface in any
    # positional lookup downstream.
    assert out.index.tolist() == list(range(len(survivors)))


@pytest.mark.parametrize("geom", [LINE_EMPTY, POLY_EMPTY, None], ids=["empty-line", "empty-polygon", "null"])
def test_drop_listed_empty_drops_every_missing_form(geom):
    """All three reach the FlatGeobuf write as a NULL geometry, whatever the feature type, so the
    fixups need no per-geometry handling. `None` is what a source publishing a null produces;
    the empties are what `set_precision` leaves behind when a feature rounds away."""
    out = _drop_listed_empty(_fid_gdf([(1, geom), (9, LINE_REAL)]), _td([], DS), DS, LISTED)
    assert out["t50_fid"].tolist() == [9]


@pytest.mark.parametrize("cast", [int, float], ids=["int", "float"])
def test_drop_listed_empty_matches_either_fid_dtype(cast):
    """pyogrio may read an integer t50_fid as float; matching must work for both."""
    out = _drop_listed_empty(_fid_gdf([(cast(1), LINE_EMPTY), (cast(9), LINE_REAL)]), _td([], DS), DS, LISTED)
    assert out["t50_fid"].tolist() == [cast(9)]


def test_drop_listed_empty_rejects_wrong_dataset():
    """A fid list matches nothing on another dataset, so a miswired fixup would otherwise pass as
    a successful no-op build."""
    with pytest.raises(ValueError, match=f"fixup for dataset '{DS}' applied to 'other_dataset'"):
        _drop_listed_empty(_fid_gdf([(9, LINE_REAL)]), _td([], "other_dataset"), DS, LISTED)


def test_drop_degenerate_fences_targets_its_own_fids():
    """Wiring, the one thing the generic tests above cannot check: that this fixup hands
    `_drop_listed_empty` the hand-checked fids and the dataset they were checked against."""
    rows = [(fid, LINE_EMPTY) for fid in DEGENERATE_FENCE_FIDS] + [(123, LINE_REAL)]
    out = drop_degenerate_fences(_fid_gdf(rows), _td([], FENCES), 60)
    assert out["t50_fid"].tolist() == [123]


def test_drop_empty_residential_areas_targets_its_own_fid():
    """As above. `None` is the form release 51 actually ships for residential area 6753838."""
    out = drop_empty_residential_areas(_fid_gdf([(6753838, None), (123, POLY_REAL)]), _td([], RESIDENTIAL), 51)
    assert out["t50_fid"].tolist() == [123]


ROADS = "nz_road_centrelines"
RELEASE_66 = Release(id=66, date=datetime(2024, 5, 16, 21, 4, 22, tzinfo=UTC))
STAMP_66 = "2024-05-16T21:04:22Z"


def _road_gdf(
    sufis: list[int],
    names: list[str | None] | None = None,
    updated_at: str | list[str] = "2024-05-16T21:04:22+00:00",
) -> gpd.GeoDataFrame:
    """A post-`normalize_fields` road frame: `metadata` already holds the raw `$rna_sufi` values
    and `created_at`/`updated_at` carry the feature's lifecycle dates - the inputs
    `build_road_metadata` has (see its docstring). `updated_at` defaults to a date whose RFC 3339
    form is `STAMP_66`, and may be a per-row list to vary the feature's last-modified."""
    stamps = updated_at if isinstance(updated_at, list) else [updated_at] * len(sufis)
    return gpd.GeoDataFrame(
        {
            "metadata": sufis,
            "name": names if names is not None else [f"ROAD {s}" for s in sufis],
            "created_at": stamps,
            "updated_at": stamps,
        },
        geometry=[LineString([(174.0, -41.0), (174.1, -41.1)]) for _ in sufis],
        crs="EPSG:4167",
    )


@pytest.fixture
def road_releases(monkeypatch):
    from . import config as config_module

    monkeypatch.setattr(config_module, "get_releases", lambda: [RELEASE_66])


def test_build_road_metadata_record_shape(road_releases):
    """The record the Postgres loader builds with `jsonb_build_array`, as JSON text."""
    out = fixups.build_road_metadata(_road_gdf([3061525]), _td([], ROADS), 66)

    assert json.loads(out["metadata"].iloc[0]) == [
        {
            "table_column": "name",
            "source": "linz_aims",
            "source_key_name": "road_id",
            "source_key_value": 3061525,
            "source_table": "roads",
            "source_column": "name",
            "source_updated_at": STAMP_66,
            "imported_at": STAMP_66,
        }
    ]


def test_build_road_metadata_leaves_unlinked_roads_null(road_releases):
    """`rna_sufi` 0 is "no AIMS road" - 60,210 of release 66's 153,518 rows. A record for road_id 0
    would assert a link to an AIMS road that does not exist."""
    out = fixups.build_road_metadata(_road_gdf([3061525, 0, 1771150]), _td([], ROADS), 66)

    assert out["metadata"].isna().tolist() == [False, True, False]


def test_build_road_metadata_stamps_the_features_last_modified(road_releases):
    """Both timestamps are the feature's own last-modified (`updated_at`), not the release being
    imported. A release-dated stamp re-stamped every unchanged feature each release, so kart saw
    all ~93k features as modified on every import."""
    out = fixups.build_road_metadata(_road_gdf([3061525], updated_at="2024-05-16T21:04:22+00:00"), _td([], ROADS), 66)

    record = json.loads(out["metadata"].iloc[0])[0]
    assert record["source_updated_at"] == record["imported_at"] == STAMP_66


def test_build_road_metadata_carries_the_stamp_forward_for_an_unchanged_feature(road_releases):
    """The whole point: a feature unchanged since an earlier release keeps that release's stamp, so
    its `metadata` bytes are identical whichever later release imports it - kart sees no change.
    Only a feature whose `updated_at` advanced (it actually changed) gets a new stamp."""
    stable = "2021-02-19T06:17:49+00:00"
    # Imported for release 66 and again for release 67; the feature did not change, so updated_at
    # stays at its 2021 value both times.
    at_66 = fixups.build_road_metadata(_road_gdf([3061525], updated_at=stable), _td([], ROADS), 66)
    at_67 = fixups.build_road_metadata(_road_gdf([3061525], updated_at=stable), _td([], ROADS), 67)

    assert at_66["metadata"].iloc[0] == at_67["metadata"].iloc[0]  # byte-identical across releases
    stamp = json.loads(at_66["metadata"].iloc[0])[0]["imported_at"]
    assert stamp == "2021-02-19T06:17:49Z"  # the feature's last-modified, not release 66 or 67

    # A feature that changed at release 67 gets that release's stamp instead.
    changed = fixups.build_road_metadata(
        _road_gdf([3061525], updated_at="2026-09-15T00:00:00+00:00"), _td([], ROADS), 67
    )
    assert json.loads(changed["metadata"].iloc[0])[0]["imported_at"] == "2026-09-15T00:00:00Z"


def test_build_road_metadata_is_byte_stable(road_releases):
    """Same input -> same bytes, keys sorted and separators fixed: dict ordering drift would read
    as a changed feature downstream."""
    gdf = _road_gdf([3061525, 3061525])
    first = fixups.build_road_metadata(gdf, _td([], ROADS), 66)["metadata"]
    second = fixups.build_road_metadata(gdf, _td([], ROADS), 66)["metadata"]

    assert first.iloc[0] == first.iloc[1] == second.iloc[0]  # repeated sufi and repeated run agree
    assert first.iloc[0].startswith('[{"imported_at":')  # sorted keys, no whitespace


def test_build_road_metadata_does_not_mutate_its_input(road_releases):
    """`transform` reassigns the returned frame, but a fixup that edited in place would also have
    rewritten the caller's copy - and the raw sufi values are unrecoverable once overwritten."""
    gdf = _road_gdf([3061525])
    fixups.build_road_metadata(gdf, _td([], ROADS), 66)

    assert gdf["metadata"].tolist() == [3061525]


def test_build_source_metadata_without_a_sentinel_keys_every_non_null(road_releases):
    """`unset_key=None` - the shape a source with no "no link" sentinel needs, so only a NULL key
    means unlinked. Exercised through the shared helper because road's sufi always has one."""
    gdf = _road_gdf([0, 7, None])
    out = fixups._build_source_metadata(gdf, _td([], ROADS), 66, ROADS, fixups.ROAD_NAME_FROM_AIMS)

    assert out["metadata"].isna().tolist() == [False, False, True]  # 0 is a real key here
    assert json.loads(out["metadata"].iloc[0])[0]["source_key_value"] == 0


def test_build_source_metadata_keeps_a_keyed_row_with_a_null_value_as_a_plain_link(road_releases):
    """A row with a real key but a null looked-up value keeps a plain link (`table_column` null)
    carrying just the key, rather than being dropped: the record has no value to explain, but the
    key still links to the source feature so a value can be matched later."""
    gdf = _road_gdf([3061525, 1771150], names=["FIRST ROAD", None])
    out = fixups._build_source_metadata(gdf, _td([], ROADS), 66, ROADS, fixups.ROAD_NAME_FROM_AIMS)

    named, linked = (json.loads(m)[0] for m in out["metadata"])
    assert named["table_column"] == "name" and named["source_key_value"] == 3061525
    assert linked["table_column"] is None and linked["source_key_value"] == 1771150


def test_build_source_metadata_writes_the_source_ref_as_json_keys(road_releases):
    """A `SourceRef`'s field names are the record's JSON keys, so a future `build_water_metadata`
    only has to declare its own ref rather than restate the record shape."""
    ref = fixups.SourceRef(
        table_column="name",
        source="nzgb_gazetteer",
        source_key_name="feat_id",
        source_table="nzgb_gaz",
        source_column="name",
    )
    out = fixups._build_source_metadata(_road_gdf([12345]), _td([], ROADS), 66, ROADS, ref)

    assert json.loads(out["metadata"].iloc[0]) == [
        {
            "table_column": "name",
            "source": "nzgb_gazetteer",
            "source_key_name": "feat_id",
            "source_key_value": 12345,
            "source_table": "nzgb_gaz",
            "source_column": "name",
            "source_updated_at": STAMP_66,
            "imported_at": STAMP_66,
        }
    ]


def test_build_road_metadata_rejects_wrong_dataset(road_releases):
    """Miswired to another dataset this would silently overwrite that dataset's `metadata`."""
    with pytest.raises(ValueError, match=f"fixup for dataset '{ROADS}' applied to 'other_dataset'"):
        fixups.build_road_metadata(_road_gdf([3061525]), _td([], "other_dataset"), 66)


def test_build_road_metadata_rejects_a_non_sufi_metadata_column(road_releases):
    """`metadata` not holding numbers means the config mapped something other than `$rna_sufi`
    into it; coercing would quietly yield an all-null column instead."""
    gdf = _road_gdf([3061525])
    gdf["metadata"] = ["not a sufi"]

    with pytest.raises((ValueError, TypeError)):
        fixups.build_road_metadata(gdf, _td([], ROADS), 66)


def _gaz_gdf(gazfeatids: list[int | None], names: list[str | None] | None = None) -> gpd.GeoDataFrame:
    """A post-`normalize_fields` frame: `metadata` already holds the raw gazetteer key and `name`
    already holds the joined lookup's name column - the only inputs `build_nzgb_metadata` has."""
    return gpd.GeoDataFrame(
        {"metadata": gazfeatids, "name": names if names is not None else [f"NAME {g}" for g in gazfeatids]},
        geometry=[Point(0, 0) for _ in gazfeatids],
        crs="EPSG:4167",
    )


def _gaz_td(
    name: str, lookup: str, key_column: str = "gazfeatid", fixups_cfg: list[dict] | None = None
) -> ThemeDataset:
    return ThemeDataset.model_validate(
        {
            "name": name,
            "source": "kart@data.koordinates.com:linz/x-topo-150k",
            "mapping": {
                "name": f"${lookup}.name",
                "metadata": {"source": f"${lookup}.{key_column}", "fixup": True},
            },
            "fixups": fixups_cfg if fixups_cfg is not None else [{"fn": "build_nzgb_metadata"}],
        }
    )


def _register_lookup(monkeypatch, name: str, dataset: str) -> None:
    from . import config as config_module

    lookup = config_module.Lookup.model_validate(
        {
            "name": name,
            "source": {"url": "git@github.com:linz/topographic-source-data", "dataset": dataset},
            "key": "t50_fid",
            "columns": ["gazfeatid", "name"],
        }
    )
    monkeypatch.setitem(config_module.LOOKUP_MAP, name, lookup)


class _FrozenDatetime(datetime):
    """Stands in for `fixups.datetime` so `build_nzgb_metadata`'s build-time stamp is deterministic."""

    @classmethod
    def now(cls, tz=None):
        return cls(2026, 1, 2, 3, 4, 5, tzinfo=tz)


BUILD_TIME_STAMP = "2026-01-02T03:04:05Z"


@pytest.fixture
def frozen_build_time(monkeypatch):
    monkeypatch.setattr(fixups, "datetime", _FrozenDatetime)


def test_build_nzgb_metadata_record_shape(road_releases, frozen_build_time, monkeypatch):
    """The record shape matches `build_road_metadata`'s - only the `SourceRef` differs - built
    entirely from the dataset's own mapping and lookup, with no per-dataset Python."""
    _register_lookup(monkeypatch, "canal_lkp", "canal_cl")
    td = _gaz_td("nz_canal_polygons_topo_150k", "canal_lkp")

    out = fixups.build_nzgb_metadata(_gaz_gdf([1043221]), td, 66)

    assert json.loads(out["metadata"].iloc[0]) == [
        {
            "table_column": "name",
            "source": "nzgb_gazetteer",
            "source_key_name": "feat_id",
            "source_key_value": 1043221,
            "source_table": "nzgb_gaz",
            "source_column": "name",
            "source_updated_at": BUILD_TIME_STAMP,
            "imported_at": BUILD_TIME_STAMP,
        }
    ]


def test_build_nzgb_metadata_is_generic_across_datasets(road_releases, monkeypatch):
    """A second dataset on a different lookup/source dataset needs no new Python - just the
    lookup/mapping/fixups wiring `build_nzgb_metadata`'s docstring describes. `source_table` names
    the gazetteer itself, not the lookup, so it stays constant across datasets - it's the dataset
    name and key value below that prove this ran against the right lookup, not a hardcoded one."""
    _register_lookup(monkeypatch, "lake_lkp", "lake_pt")
    td = _gaz_td("nz_lake_polygons_topo_150k", "lake_lkp")

    out = fixups.build_nzgb_metadata(_gaz_gdf([555]), td, 66)

    record = json.loads(out["metadata"].iloc[0])[0]
    assert record["source_table"] == "nzgb_gaz"
    assert record["source_key_value"] == 555


def test_build_nzgb_metadata_keeps_a_gazfeatid_without_a_name_as_a_plain_link(road_releases, monkeypatch):
    """The gazetteer lookup can match a `gazfeatid` while carrying no `name` for it. Like a road
    with a sufi but no name, such a row keeps a plain link (`table_column` null) carrying just the
    key rather than being dropped - the match can gain a name later."""
    _register_lookup(monkeypatch, "canal_lkp", "canal_cl")
    td = _gaz_td("nz_canal_polygons_topo_150k", "canal_lkp")

    out = fixups.build_nzgb_metadata(_gaz_gdf([1043221, 999], names=["Grand Canal", None]), td, 66)

    named, linked = (json.loads(m)[0] for m in out["metadata"])
    assert named["table_column"] == "name" and named["source_key_value"] == 1043221
    assert linked["table_column"] is None and linked["source_key_value"] == 999


def test_build_nzgb_metadata_leaves_an_unmatched_gazfeatid_null(road_releases, monkeypatch):
    """A joined key of 0 is the gazetteer lookup's "no match" sentinel, not a real `feat_id`, so the
    row links nowhere - it gets NULL `metadata` whether or not it carries a name, rather than a plain
    link to a gazetteer feature `0` that does not exist."""
    _register_lookup(monkeypatch, "canal_lkp", "canal_cl")
    td = _gaz_td("nz_canal_polygons_topo_150k", "canal_lkp")

    out = fixups.build_nzgb_metadata(
        _gaz_gdf([1043221, 0, 0], names=["Grand Canal", "Named But Unmatched", None]), td, 66
    )

    assert out["metadata"].isna().tolist() == [False, True, True]


def test_build_nzgb_metadata_rejects_a_metadata_column_not_shaped_as_a_lookup_ref(road_releases):
    td = _gaz_td("ds", "canal_lkp")
    td.mapping["metadata"] = {"source": None, "fixup": True}

    with pytest.raises(ValueError, match="must be mapped as '\\$<lookup>.<key column>'"):
        fixups.build_nzgb_metadata(_gaz_gdf([1]), td, 66)


def test_build_nzgb_metadata_rejects_name_mapped_off_a_different_lookup(road_releases, monkeypatch):
    """`name` and `metadata` disagreeing on which lookup fed them is exactly the kind of copy-paste
    mistake the generic fixup can't otherwise catch, since it trusts `metadata`'s lookup by default."""
    _register_lookup(monkeypatch, "canal_lkp", "canal_cl")
    td = _gaz_td("ds", "canal_lkp")
    td.mapping["name"] = "$other_lkp.name"

    with pytest.raises(ValueError, match="must be mapped as '\\$canal_lkp.name'"):
        fixups.build_nzgb_metadata(_gaz_gdf([1]), td, 66)


def test_build_nzgb_metadata_accepts_name_read_straight_from_source(road_releases, monkeypatch):
    """Datasets whose LDS `name` already mirrors the gazetteer read it with `$` instead of the
    lookup, so a t50_fid that misses the join keeps its source name. `metadata` still links the
    feature to its gazetteer record via the lookup key, so a record is still built."""
    _register_lookup(monkeypatch, "drain_lkp", "drain_cl")
    td = _gaz_td("nz_drain_centrelines_topo_150k", "drain_lkp")
    td.mapping["name"] = "$"

    out = fixups.build_nzgb_metadata(_gaz_gdf([1043221]), td, 66)

    assert json.loads(out["metadata"].iloc[0])[0]["source_key_value"] == 1043221


def test_build_nzgb_metadata_rejects_an_unknown_lookup(road_releases):
    td = _gaz_td("ds", "no_such_lookup")

    with pytest.raises(ValueError, match="unknown lookup 'no_such_lookup'"):
        fixups.build_nzgb_metadata(_gaz_gdf([1]), td, 66)


CARTO_SYMBOL_KEY = "11111111-1111-1111-1111-111111111111"


def _carto_symbol_gdf(feature_ids: list[str | None]) -> gpd.GeoDataFrame:
    """A post-`normalize_fields` frame: `metadata` already holds the joined feature's UUID."""
    return gpd.GeoDataFrame({"metadata": feature_ids}, geometry=[Point(0, 0) for _ in feature_ids], crs="EPSG:2193")


def _carto_symbol_td(monkeypatch, lookup: str, repo: str) -> ThemeDataset:
    """A carto_symbol dataset mapping `$<lookup>.id` into `metadata`, with that lookup registered."""
    from . import config as config_module

    monkeypatch.setitem(
        config_module.LOOKUP_MAP,
        lookup,
        config_module.Lookup(
            name=lookup,
            source=config_module.Source(url=f"git@github.com:linz/{repo}", dataset=lookup),
            columns=["id"],
            geometry=True,
        ),
    )
    return ThemeDataset.model_validate(
        {
            "name": "sym",
            "source": "kart@data.koordinates.com:linz/x-topo-150k",
            "mapping": {"metadata": {"source": f"${lookup}.id", "fixup": True}},
        }
    )


def test_build_carto_symbol_metadata_record_shape(road_releases, frozen_build_time, monkeypatch):
    """A plain link: `table_column` null and the UUID key stored as a JSON string."""
    td = _carto_symbol_td(monkeypatch, "land_use", "topographic-data")

    out = fixups.build_carto_symbol_metadata(_carto_symbol_gdf([CARTO_SYMBOL_KEY]), td, 66)

    assert json.loads(out["metadata"].iloc[0]) == [
        {
            "table_column": None,
            "source": "topographic_data",
            "source_key_name": "id",
            "source_key_value": CARTO_SYMBOL_KEY,
            "source_table": "land_use",
            "source_column": "id",
            "source_updated_at": BUILD_TIME_STAMP,
            "imported_at": BUILD_TIME_STAMP,
        }
    ]


def test_build_carto_symbol_metadata_source_is_the_lookups_repo(road_releases, monkeypatch):
    td = _carto_symbol_td(monkeypatch, "contour", "topographic-contour-data")

    out = fixups.build_carto_symbol_metadata(_carto_symbol_gdf([CARTO_SYMBOL_KEY]), td, 66)

    assert json.loads(out["metadata"].iloc[0])[0]["source"] == "topographic_contour_data"


def test_build_carto_symbol_metadata_source_is_a_theme_lookups_target_repo(road_releases, monkeypatch):
    """A theme lookup's features land in its theme's target repo, under the theme's name."""
    from . import config as config_module

    monkeypatch.setitem(
        config_module.LOOKUP_MAP,
        "road_line",
        config_module.Lookup(name="road_line", theme="road_line", columns=["id"], geometry=True),
    )
    td = ThemeDataset.model_validate(
        {
            "name": "sym",
            "source": "kart@data.koordinates.com:linz/x-topo-150k",
            "mapping": {"metadata": {"source": "$road_line.id", "fixup": True}},
        }
    )

    out = fixups.build_carto_symbol_metadata(_carto_symbol_gdf([CARTO_SYMBOL_KEY]), td, 66)

    record = json.loads(out["metadata"].iloc[0])[0]
    assert (record["source"], record["source_table"]) == ("topographic_data", "road_line")


def test_build_carto_symbol_metadata_leaves_unmatched_symbols_null(road_releases, monkeypatch):
    td = _carto_symbol_td(monkeypatch, "land_use", "topographic-data")

    out = fixups.build_carto_symbol_metadata(_carto_symbol_gdf([CARTO_SYMBOL_KEY, None]), td, 66)

    assert out["metadata"].isna().tolist() == [False, True]


def _status_of_a(gdf: gpd.GeoDataFrame) -> str:
    return gdf.loc[gdf["name"] == "a", "status"].iloc[0]


def _setup_shared_source(tmp_path, monkeypatch, *, fixups_cfg: list[dict]):
    """Two releases (60, 66) backed by one shared source file (mimicking the
    export-stage symlink dedup), a matching lifecycle, and a 'flag_a' fixup."""

    def flag_a(gdf, td, release_id):
        gdf.loc[gdf["name"] == "a", "status"] = "FIXED"
        return gdf

    monkeypatch.setitem(fixups.FIXUPS, "flag_a", flag_a)

    td = ThemeDataset.model_validate(
        {
            "name": "ds",
            "source": "kart@data.koordinates.com:linz/x-topo-150k",
            "mapping": {"name": "$", "status": "$"},
            "fixups": fixups_cfg,
        }
    )
    theme = Theme(name="t", target_repo="r", target_epsg="EPSG:4326", schema_version={"default": "v0.3"}, datasets=[td])
    releases = [Release(id=60, date=datetime(2020, 1, 1)), Release(id=66, date=datetime(2021, 1, 1))]

    monkeypatch.setattr(transform, "get_themes", lambda: [theme])
    monkeypatch.setattr(transform, "get_releases", lambda: releases)
    monkeypatch.setattr(export_paths, "EXPORT_DIR", tmp_path / "export")
    monkeypatch.setattr(export_paths, "get_source_entry", lambda _: td)
    monkeypatch.setattr(transform, "WORKING_TRANSFORM_DIR", tmp_path / "transform")
    monkeypatch.setattr(fid_lifecycle, "WORKING_LIFECYCLE_DIR", tmp_path / "lifecycle")

    src = gpd.GeoDataFrame(
        {"t50_fid": [1, 2], "name": ["a", "b"], "status": ["live", "live"]},
        geometry=[Point(0, 0), Point(1, 1)],
        crs="EPSG:4326",
    )
    entry_dir = export_paths.export_entry_dir("ds")
    entry_dir.mkdir(parents=True)
    src_file = export_paths.entry_commit_file("ds", "commit")
    write_export(src, src_file)
    export_paths.write_releases_map(
        entry_dir,
        "ds",
        {
            60: {"commit": "commit", "commit_time": "2020-01-01T00:00:00+00:00", "location": src_file.name},
            66: {"commit": "commit", "commit_time": "2020-01-01T00:00:00+00:00", "location": src_file.name},
        },
    )

    lifecycle_dir = tmp_path / "lifecycle"
    lifecycle_dir.mkdir()
    (lifecycle_dir / "ds_release60-66.json").write_text(
        json.dumps(
            {
                "1": {"id": "id-1", "created_at": "2020-01-01T00:00:00+00:00"},
                "2": {"id": "id-2", "created_at": "2020-01-01T00:00:00+00:00"},
            }
        )
    )


def test_fixup_on_non_canonical_release_is_rejected(tmp_path, monkeypatch):
    """Releases 60 and 66 share one source file; 60 is canonical (transformed),
    66 just symlinks to it. A fixup gated to 66 could never run -> config error."""
    _setup_shared_source(tmp_path, monkeypatch, fixups_cfg=[{"fn": "flag_a", "releases": [66]}])

    with pytest.raises(Exception, match="gate the fixup to the canonical release 60"):
        transform.transform_dataset_release("ds", 66)


def test_fixup_on_canonical_release_is_inherited_by_group(tmp_path, monkeypatch):
    """A fixup gated to the canonical release applies during its transform and is
    inherited by the source-sharing release via symlink (dedup preserved)."""
    _setup_shared_source(tmp_path, monkeypatch, fixups_cfg=[{"fn": "flag_a", "releases": [60]}])

    out66 = transform.transform_dataset_release("ds", 66)
    assert os.path.islink(out66)  # still deduped
    assert _status_of_a(transform.read_transform(out66)) == "FIXED"  # inherits the canonical's fix


def test_non_fixup_dataset_still_reuses_shared_source(tmp_path, monkeypatch):
    """Without fixups, a release sharing a source reuses the canonical transform
    via symlink (the dedup optimization is preserved)."""
    _setup_shared_source(tmp_path, monkeypatch, fixups_cfg=[])

    out66 = transform.transform_dataset_release("ds", 66)
    assert os.path.islink(out66)


def _contour_number_gdf() -> gpd.GeoDataFrame:
    """Two labels on the same contour direction, with downhill on opposite sides, plus one
    whose nearest-contour join found nothing so `label` is null."""
    return gpd.GeoDataFrame(
        {
            "orientation": [np.radians(30), np.radians(30), np.radians(30)],  # radians CCW from east
            "cont_rota": [150.0, 330.0, 150.0],  # degrees CW from north, downhill, either side
            "label": [100.0, 250.0, np.nan],
        },
        geometry=[Point(1600000, 5400000)] * 3,
        crs="EPSG:2193",
    )


def test_contour_number_orients_the_label_and_renders_the_elevation():
    """The tangent is radians counter-clockwise from east and the renderer wants degrees
    clockwise from east, so an unflipped label comes out as `-degrees(orientation)`. Where
    downhill sits on the other side of the contour the label is turned 180 degrees to keep
    the digits facing uphill."""
    out = fixups.contour_number(_contour_number_gdf(), _td([], name="contour_number"), 66)

    # 30 degrees CCW from east -> -30 -> 330 for the label that needs no flip
    assert out["orientation"].tolist() == [330, 150, 330]
    assert out["label"].tolist()[:2] == ["100", "250"]


def test_orientation_degrees_converts_radians_to_clockwise_degrees():
    """Source `orientatn` is radians counter-clockwise from east; the symbol renderer wants
    integer degrees clockwise from east (the nztopo50_carto_symbol convention). A null stays null."""
    gdf = gpd.GeoDataFrame(
        {"orientation": [np.radians(30), np.radians(90), 0.0, np.nan]},
        geometry=[Point(0, 0)] * 4,
        crs="EPSG:4167",
    )
    out = fixups.orientation_degrees(gdf, _td([], name="building_point"), 66)

    assert out["orientation"].tolist()[:3] == [330, 270, 0]
    assert pd.isna(out["orientation"].tolist()[3])
    assert out["orientation"].dtype == "Int32"


GRID = "nztopo50_grid"
DMS_GRID = "nztopo50_dms_grid"

# A 2x3 grid, small enough to assert line by line: eastings [0, 10], northings [0, 10, 20].
TINY = {
    "bounds": (0.0, 0.0, 10.0, 20.0),
    "directions": ("easting", "northing"),
    "interval": 10.0,
    "crs": "EPSG:2193",
    "vertices": 2,
    "margin": 0,
}


def _grid_gdf(crs: str = "EPSG:2193", rows: list[tuple[str, float, str]] | None = None) -> gpd.GeoDataFrame:
    """The source grid; only its CRS is read, so `rows` proves nothing else reaches the output."""
    rows = rows or []
    return gpd.GeoDataFrame(
        {
            "id": [fid for _, _, fid in rows],
            "t50_fid": [None] * len(rows),
            "direction": [d for d, _, _ in rows],
            "value": [v for _, v, _ in rows],
        },
        geometry=np.array([LINE_REAL] * len(rows), dtype=object),
        crs=crs,
    )


def _tiny(gdf: gpd.GeoDataFrame | None = None, *, release_id: int = 66, name: str = GRID, **overrides):
    return _generate_grid_features(
        _grid_gdf() if gdf is None else gdf, _td([], name), release_id, **{**TINY, **overrides}
    )


def _values(out: gpd.GeoDataFrame, direction: str) -> list[float]:
    return sorted(out.loc[out["direction"] == direction, "value"])


@pytest.mark.parametrize(
    "direction, values, held, swept",
    [
        ("easting", [0.0, 10.0, 20.0], 1, [0.0, 10.0]),
        ("northing", [0.0, 10.0], 0, [0.0, 20.0]),
    ],
)
def test_grid_lines_run_along_their_named_axis(direction, values, held, swept):
    """`direction` names the axis a line runs along, both wound low to high; get it backwards and
    every coordinate pair transposes."""
    lines = (out := _tiny())[out["direction"] == direction]
    assert lines["value"].tolist() == values
    for value, geom in zip(lines["value"], lines.geometry, strict=True):
        coords = list(zip(*geom.coords, strict=True))
        assert set(coords[held]) == {value}
        assert list(coords[1 - held]) == swept


@pytest.mark.parametrize(
    "bounds, margin, eastings, northings",
    [
        ((0.0, 0.0, 10.0, 20.0), 0, [0.0, 10.0], [0.0, 10.0, 20.0]),
        ((1.0, 1.0, 19.0, 9.0), 0, [0.0, 10.0, 20.0], [0.0, 10.0]),
        ((1.0, 1.0, 19.0, 9.0), 1, [-10.0, 0.0, 10.0, 20.0, 30.0], [-10.0, 0.0, 10.0, 20.0]),
    ],
    ids=["aligned", "snapped-outward", "margin"],
)
def test_grid_extent_snaps_outward_and_honours_margin(bounds, margin, eastings, northings):
    """Snapping is always outward, so no sheet falls outside the ruling."""
    out = _tiny(bounds=bounds, margin=margin)
    assert (_values(out, "northing"), _values(out, "easting")) == (eastings, northings)


def test_grid_ids_ignore_the_source_and_the_release():
    """Ids depend only on dataset and position, so a rebuild is a geometry diff, not id churn."""
    out = _tiny(_grid_gdf(rows=[("easting", 0.0, "id-from-source")]))
    assert out["id"].tolist() == _tiny(release_id=30)["id"].tolist()
    assert "id-from-source" not in out["id"].tolist()


def test_grid_ids_are_unique_and_namespaced_per_dataset():
    """Both grids rule lines at the same `value`, so the dataset name must be in the hash."""
    nztm, dms = _tiny(name=GRID), _tiny(name=DMS_GRID)
    assert nztm["id"].nunique() == len(nztm)
    assert set(nztm["id"]).isdisjoint(dms["id"])


def test_grid_output_shape():
    out = _tiny()
    assert out.columns.tolist() == ["id", "created_at", "updated_at", "direction", "value", "metadata", "geometry"]
    assert out.index.tolist() == list(range(len(out)))  # theme.py does positional lookups
    assert out.geometry.is_valid.all()


def test_grid_carries_its_own_lifecycle_and_null_metadata():
    """The grid replaces the source rows, so the pipeline's lifecycle columns don't survive; it pins its own."""
    from .assets.theme import _to_rfc3339

    out = _tiny(_grid_gdf(rows=[("easting", 0.0, "id-from-source")]))
    assert _to_rfc3339(out["created_at"]).unique().tolist() == ["2015-11-19T02:33:32Z"]
    assert out["updated_at"].tolist() == out["created_at"].tolist()
    assert out["metadata"].isna().all()


def test_grid_is_reprojected_into_the_source_crs_with_every_vertex():
    """Ruled in the grid's own CRS, handed back in the release's, densification intact."""
    out = _tiny(crs="EPSG:4326", bounds=(174.0, -41.0, 175.0, -40.0), interval=0.5, vertices=7)
    assert out.crs.to_epsg() == 2193
    assert {len(g.coords) for g in out.geometry} == {7}


def test_grid_densified_lines_bow_once_reprojected():
    """Why `vertices` exists: a projected parallel is a curve, and two points would cut its chord."""
    out = _tiny(crs="EPSG:4326", bounds=(174.0, -42.0, 176.0, -40.0), interval=2.0, vertices=101)
    parallel = out.loc[out["direction"] == "easting"].geometry.iloc[0]
    chord = LineString([parallel.coords[0], parallel.coords[-1]])
    assert parallel.hausdorff_distance(chord) > 100  # metres of bow, in EPSG:2193


@pytest.mark.parametrize(
    "fn, directions, vertices, interval, extent",
    [
        (
            generate_nztm_grid_features,
            ("easting", "northing"),
            2,
            1_000.0,
            (1_083_000, 2_093_000, 4_721_000, 6_235_000),
        ),
        (generate_dms_grid_features, ("longitude", "latitude"), 1_001, 1 / 60, (166.0, 180.0, -48.0, -34.0)),
    ],
    ids=["nztm", "dms"],
)
def test_grid_fixups_are_wired_to_their_own_settings(fn, directions, vertices, interval, extent):
    """The one thing the tests above cannot see: a swap between these bare settings."""
    out = fn(_grid_gdf(), _td([], GRID), 66)
    assert out.crs.to_epsg() == 2193  # the source frame's CRS, whatever the grid is ruled in
    assert {len(g.coords) for g in out.geometry} == {vertices}
    along_x, along_y = directions
    lons, lats = _values(out, along_y), _values(out, along_x)
    assert (lons[0], lons[-1], lats[0], lats[-1]) == extent
    assert lats[1] - lats[0] == pytest.approx(interval)


def _seed_sea_transforms(tmp_path, monkeypatch):
    """Seed release_66 coastline + island transforms and point the config at them.

    A single closed coastline loop around a name-reference point (so `coastline_polygon` can name the
    land) plus one offshore island, both written as this release's transform outputs.
    """
    from data_prep.coastline_polygon import NAME_REFERENCE_POINTS
    from data_prep.parquet_utils import NZGD2000, NZTM2000
    from shapely.geometry import box

    _name, (px, py) = next(iter(NAME_REFERENCE_POINTS.items()))
    land_box = box(px - 100_000, py - 100_000, px + 100_000, py + 100_000)
    coastline_line = gpd.GeoSeries([LineString(land_box.exterior.coords)], crs=NZTM2000).to_crs(NZGD2000).iloc[0]
    # Just off the coast: its dataset bounds overlap the mainland coastline extent (so the per-dataset
    # offshore filter keeps it) while it lies outside the land polygon itself (a real offshore island).
    island_poly = (
        gpd.GeoSeries([box(px + 95_000, py + 50_000, px + 130_000, py + 60_000)], crs=NZTM2000).to_crs(NZGD2000).iloc[0]
    )

    release_dir = tmp_path / "release_66"
    release_dir.mkdir()

    ts = "2020-01-01T00:00:00+00:00"
    gpd.GeoDataFrame(
        {"id": ["c1"], "created_at": [ts], "updated_at": [ts], "t50_fid": [1], "type": ["coastline"]},
        geometry=[coastline_line],
        crs=NZGD2000,
    ).to_parquet(release_dir / "nz_coastlines.parquet")
    gpd.GeoDataFrame(
        {
            "id": ["i1"],
            "created_at": [ts],
            "updated_at": [ts],
            "t50_fid": [None],
            "type": ["island"],
            "name": ["Test Island"],
            "group_name": [None],
        },
        geometry=[island_poly],
        crs=NZGD2000,
    ).to_parquet(release_dir / "nz_islands.parquet")

    def theme(name, dataset):
        return Theme.model_validate(
            {
                "name": name,
                "target_repo": "x",
                "target_epsg": "EPSG:4167",
                "schema_version": {"default": "v0.3"},
                "datasets": [{"name": dataset, "source": "kart@data.koordinates.com:linz/x-topo-150k"}],
            }
        )

    themes = {"coastline": theme("coastline", "nz_coastlines"), "island": theme("island", "nz_islands")}
    monkeypatch.setattr("kart_import.config.WORKING_TRANSFORM_DIR", tmp_path)
    monkeypatch.setattr("kart_import.config.get_theme_by_name", lambda name: themes[name])


def test_generate_sea_polygon_builds_moana_from_transforms(tmp_path, monkeypatch):
    _seed_sea_transforms(tmp_path, monkeypatch)

    placeholder = gpd.GeoDataFrame({"x": [0]}, geometry=[Point(0, 0)], crs="EPSG:4167")
    out = generate_sea_polygon(placeholder, _td([{"fn": "generate_sea_polygon"}], "moana"), 66)

    assert not out.empty
    assert set(out["type"].unique()) == {"moana"}
    assert out.crs.to_epsg() == 4167
    assert (out.geometry.geom_type == "Polygon").all()
    assert out["t50_fid"].isna().all()
    assert (out["theme"] == "land_cover").all()
    # every moana feature carries a derived identity and timestamps
    for column in ("id", "created_at", "updated_at"):
        assert out[column].notna().all()
    # attributes that don't apply to the sea are left NULL
    for column in ("subtype", "name", "group_name", "height", "elevation", "perennial", "temperature_indicator"):
        assert out[column].isna().all()


CARTO_TEXT_STYLING_FIELDS = (
    "font",
    "style",
    "colour",
    "size",
    "offset",
    "placement",
    "text_anchor",
    "label_anchor",
    "char_place",
    "char_distance",
)


def _carto_text_gdf(rows: list[dict]) -> gpd.GeoDataFrame:
    """A frame shaped like `normalize_fields`' output for linz_carto_text: the five decode
    inputs typed as the schema types them, and the ten styling fields seeded null."""
    gdf = gpd.GeoDataFrame(
        {
            "text_bend": pd.array([r["bend"] for r in rows], dtype="Int32"),
            "text_height": pd.array([r["height"] for r in rows], dtype="Float64"),
            "text_colour": pd.array([r["colour"] for r in rows], dtype="Int32"),
            "text_font": pd.array([r["font"] for r in rows], dtype="string"),
            "text_placement": pd.array([r["place"] for r in rows], dtype="Int32"),
        },
        geometry=[Point(0, 0)] * len(rows),
        crs="EPSG:2193",
    )
    for field in CARTO_TEXT_STYLING_FIELDS:
        gdf[field] = pd.NA
    return gdf


def test_carto_text_styling_fills_a_matched_key_from_the_table():
    """A row whose derived key is in `carto_text_styling.csv` gets the table's values, the
    decoded colour/style, and the constant font. Empty table cells stay null."""
    gdf = _carto_text_gdf([{"bend": 0, "height": 0.0012, "place": 1, "font": "ATTriumMou-Cond", "colour": 9}])
    row = carto_text_styling(gdf, _td([], "linz_carto_text"), 66).iloc[0]

    assert row["colour"] == "black"
    assert row["style"] == "Narrow"
    assert row["font"] == CARTO_TEXT_FONT
    assert row["size"] == 5.0
    assert row["offset"] == -1.6
    assert row["placement"] == "AL"
    assert row["char_place"] == "StretchCharacterSpacingToFit"
    assert pd.isna(row["text_anchor"])
    assert pd.isna(row["label_anchor"])
    assert pd.isna(row["char_distance"])


def test_carto_text_styling_matches_a_point_scale_height_and_strips_text_anchor():
    """`text_height` is matched to 4 dp, so the point-scale value 67.0 keys the table the same
    way a metre-scale value does. The table's string cells are stripped of surrounding whitespace,
    so `text_anchor` comes back as the clean `carto_textanchor` value (`start`)."""
    gdf = _carto_text_gdf([{"bend": 0, "height": 67.0, "place": 31, "font": "ATTriumMou-Cond", "colour": 9}])
    row = carto_text_styling(gdf, _td([], "linz_carto_text"), 66).iloc[0]

    assert row["style"] == "Narrow"
    assert row["size"] == 5.5
    assert row["offset"] == -2.0
    assert row["text_anchor"] == "start"
    assert row["label_anchor"] == 0.0


def test_carto_text_styling_decodes_colour_codes():
    """`text_colour` 5 and 6 decode to warm_red / process_blue; the map itself is the contract."""
    assert CARTO_TEXT_COLOUR == {9: "black", 5: "warm_red", 6: "process_blue"}
    assert CARTO_TEXT_STYLE["ATTriumMou-CondItalic"] == "Narrow Italic"
    assert CARTO_TEXT_STYLE["Courier Bold Oblique"] == "Regular"


def test_carto_text_styling_leaves_an_unmatched_key_null():
    """A key absent from the table (matched nothing in the legacy process either) keeps every
    styling field null rather than inventing a value."""
    gdf = _carto_text_gdf([{"bend": 0, "height": 0.0014, "place": 1, "font": "ATTrium-Italic", "colour": 9}])
    row = carto_text_styling(gdf, _td([], "linz_carto_text"), 66).iloc[0]

    for field in CARTO_TEXT_STYLING_FIELDS:
        assert pd.isna(row[field]), field


def test_carto_text_styling_odd_colour_code_stays_unstyled():
    """An unlisted `text_colour` decodes to the black fallback, but with no table row for its
    full key the feature is left unstyled - reproducing the legacy blank."""
    gdf = _carto_text_gdf([{"bend": 1, "height": 15.0, "place": 1, "font": "ATTrium-Italic", "colour": 3348}])
    row = carto_text_styling(gdf, _td([], "linz_carto_text"), 66).iloc[0]

    for field in CARTO_TEXT_STYLING_FIELDS:
        assert pd.isna(row[field]), field


def test_carto_text_styling_requires_its_key_columns():
    gdf = _carto_text_gdf([{"bend": 0, "height": 0.0012, "place": 1, "font": "ATTriumMou-Cond", "colour": 9}])
    with pytest.raises(ValueError, match="text_font"):
        carto_text_styling(gdf.drop(columns="text_font"), _td([], "linz_carto_text"), 66)


def test_carto_text_example_point_id_two_pass(monkeypatch):
    """Only the map-sheet example points are candidates. Pass 1 links a name carried by exactly
    one label - however far away; pass 2 sends a name shared by several labels to the nearest one
    within 200 m, leaving > 200 m and unmatched labels null."""
    from . import config
    from .assets import transform as transform_mod

    # The four features a map sheet nominates as its example point.
    map_sheet = pd.DataFrame({"example_point_id": ["tp0", "gnW", "gn1153", "gn2413"]})
    trig_point = gpd.GeoDataFrame(
        {"id": ["tp0"], "code": ["A1AA"]},
        geometry=[Point(1000, 2000)],
        crs="EPSG:2193",
    )
    geographic_name = gpd.GeoDataFrame(
        {"id": ["gnW", "gn1153", "gn2413"], "name": ["Windsor Point", "1153", "2413"]},
        geometry=[Point(0, 0), Point(5000, 6000), Point(8000, 8000)],
        crs="EPSG:2193",
    )
    frames = {"ms": map_sheet, "tp": trig_point, "gn": geographic_name}

    def fake_theme(name):
        dataset_name = {"nztopo50_map_sheet": "ms", "trig_point": "tp", "geographic_name": "gn"}[name]
        return Theme(
            name=name,
            target_repo="r",
            target_epsg="EPSG:2193",
            schema_version={"default": "v0.3"},
            datasets=[
                ThemeDataset.model_validate(
                    {"name": dataset_name, "source": "kart@data.koordinates.com:linz/x-topo-150k"}
                )
            ],
        )

    monkeypatch.setattr(config, "get_theme_by_name", fake_theme)
    monkeypatch.setattr(transform_mod, "read_transform", lambda path: frames[path.stem])

    gdf = gpd.GeoDataFrame(
        {
            "full_text": [
                "A1AA",  # one label, on the trig -> tp0
                "Windsor Point",  # one label, 600 m away -> gnW (name match ignores distance)
                "1153",  # three labels -> nearest within 200 m wins
                "1153",
                "1153",
                "2413",  # two labels -> nearest is 250 m away -> null
                "2413",
                "Nowhere",  # not an example point -> null
            ]
        },
        geometry=[
            Point(1050, 2000),
            Point(600, 0),
            Point(5010, 6000),  # 10 m from gn1153
            Point(50000, 60000),
            Point(60000, 60000),
            Point(8250, 8000),  # 250 m from gn2413
            Point(90000, 8000),
            Point(0, 0),
        ],
        crs="EPSG:2193",
    )

    out = fixups.carto_text_example_point_id(gdf, _td([], "linz_carto_text"), 66)
    result = list(out["example_point_id"])

    assert result[0] == "tp0"
    assert result[1] == "gnW"
    assert result[2] == "gn1153"
    assert pd.isna(result[3])
    assert pd.isna(result[4])
    assert pd.isna(result[5])
    assert pd.isna(result[6])
    assert pd.isna(result[7])


def test_polygonize_boundaries_joins_sheet_pieces_into_areas():
    gdf = gpd.GeoDataFrame(
        {"id": ["b", "a", "c"], "type": ["restricted_area", "restricted_area", "restricted_area"]},
        geometry=[
            LineString([(1, 0), (0, 0), (0, 1), (1, 1)]),
            LineString([(1, 1), (2, 1), (2, 0), (1, 0)]),
            LineString([(5, 0), (6, 0), (5, 1), (5, 0)]),
        ],
        crs="EPSG:4167",
    )

    out = fixups.polygonize_boundaries(gdf, _td([]), 70).sort_values("id").reset_index(drop=True)

    assert out["id"].tolist() == ["a", "c"]
    assert out.geom_type.tolist() == ["Polygon", "Polygon"]
    assert out.geometry[0].area == pytest.approx(2)
    assert out.geometry[1].area == pytest.approx(0.5)
    assert out["type"].tolist() == ["restricted_area", "restricted_area"]
