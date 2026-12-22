"""Dataset fixups: per-dataset, release-aware patches.

A fixup is an arbitrary function that takes a (already field-normalized)
GeoDataFrame plus the release id and returns the corrected frame. Use them for
one-off data repairs that can't be expressed declaratively in a theme's
`mapping` or `corrections` - setting a column on specific records, or dropping
records the source publishes broken (see `drop_degenerate_fences`).

Register a fixup by adding it to ``FIXUPS``; reference it from a dataset in the
theme config:

    fixups:
      - fn: drop_empty_residential_areas
        releases: [51]   # omit `releases` to apply to every release

Config loading validates that every referenced ``fn`` exists here, so a typo
fails at load time rather than mid-run. A fixup gated to a release that shares
its transform with an earlier one is rejected too, since it would never run;
gate it to that earlier release instead.

Prefer identifying records by a stable key (t50_fid) over anything positional,
and where a repair can be skipped safely - a record already fixed upstream -
gate on the data rather than the release, so a stale fixup fades out on its own
rather than corrupting a later snapshot.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime
from functools import cache
from typing import TYPE_CHECKING, NamedTuple

from .fixups_map_sheet import (
    gazetteer_name,
    map_sheet_drop_index_sheets,
    map_sheet_example_name_fixes,
    map_sheet_example_point_id,
    map_sheet_origin,
    map_sheet_published,
    map_sheet_t50_fid,
)
from .fixups_text_encoding import text_encoding

logger = logging.getLogger("kart_import")


if TYPE_CHECKING:
    import geopandas as gpd
    import pandas as pd

    from kart_import.config import Lookup, ThemeDataset

# (gdf, td, release_id) -> gdf
Fixup = Callable[["gpd.GeoDataFrame", "ThemeDataset", int], "gpd.GeoDataFrame"]


def _drop_listed_empty(
    gdf: gpd.GeoDataFrame,
    td: ThemeDataset,
    dataset: str,
    t50_fids: set[int],
) -> gpd.GeoDataFrame:
    """Drop the listed t50_fids of `dataset`, but only where the geometry is actually missing.

    The FlatGeobuf driver refuses an empty or NULL geometry while building a spatial index
    ("NULL geometry not supported with spatial index"), so one such feature fails the whole
    theme write.

    Gating on the geometry rather than the release is what lets the fid list be permanent: a
    fid whose geometry is present is kept and logged, so a feature repaired upstream is not
    deleted forever by a list nobody thought to trim.

    `dataset` names what the fid list was checked against. Wired to any other dataset the fids
    would simply match nothing, so the mistake would pass as a successful no-op build rather
    than an error.
    """
    import pandas as pd

    if td.name != dataset:
        raise ValueError(f"fixup for dataset '{dataset}' applied to '{td.name}'")

    fids = pd.to_numeric(gdf["t50_fid"], errors="coerce")
    listed = fids.isin(t50_fids)
    if not listed.any():
        return gdf

    # `isna` as well as `is_empty`: a NULL geometry fails the FlatGeobuf write the same way.
    missing = gdf.geometry.is_empty | gdf.geometry.isna()

    # Warn rather than drop: the fid is on the list but the source now carries a geometry for it,
    # so the list has outlived the defect and this fid can come off it.
    if (repaired := listed & ~missing).any():
        logger.warning(
            "listed fid now has geometry, keeping it",
            extra={"t50_fids": sorted(fids[repaired].astype(int).tolist())},
        )

    drop = listed & missing
    if not drop.any():
        return gdf

    logger.info(
        "dropping listed fids with no geometry",
        extra={"t50_fids": sorted(fids[drop].astype(int).tolist())},
    )
    return gdf[~drop].reset_index(drop=True)


def drop_degenerate_fences(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Drop four zero-length nz_fence_centrelines features.

    All four are the same 0.5 micrometre two-vertex line in EPSG:2193
    (1756000.000000001 5420267.181827734 -> ...182310526), present from the 2020-02-16 source
    snapshot on. Both vertices land in the same 1e-8 degree cell, so `set_precision` collapses
    them to LINESTRING EMPTY.

    Absent in releases 52-55 and back in 56+, hence the geometry gate rather than a release gate;
    see `_drop_listed_empty`.
    """
    return _drop_listed_empty(gdf, td, "nz_fence_centrelines", {7640059, 7640098, 7704786, 7704787})


def drop_empty_residential_areas(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Drop the one nz_residential_area_polygons feature the source publishes with no geometry.

    t50_fid 6753838 (Taihape): the 2020-11-17 snapshot (release 51) is the only one where
    the source contains a null geometry for this fid, and `kart export` reproduces that null verbatim.

    Gated to release 51 in the config. The fid is present in all 21 snapshots, so an ungated fixup
    would log the "now has geometry" warning on 20 of them.
    """
    return _drop_listed_empty(gdf, td, "nz_residential_area_polygons", {6753838})


def drop_degenerate_roads(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Drop two zero-length nz_road_centrelines features.

    Both are two-vertex lines whose vertices share a 1e-8 degree cell, so `set_precision`
    collapses them to LINESTRING EMPTY - the same defect as `drop_degenerate_fences`:
      6635943 "MINGAROA ROAD", releases 42-45, ~0.1mm apart in EPSG:2193
      8532247 "DEATHS ROAD", release 66, ~0.1mm apart

    Neither fid appears in any other release, so the geometry gate never fires the
    "now has geometry" warning and no release gate is needed; see `_drop_listed_empty`.
    """
    return _drop_listed_empty(gdf, td, "nz_road_centrelines", {6635943, 8532247})


def drop_records_with_null_name(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Drop records where the name field is null."""
    if "name" not in gdf.columns:
        logger.warning(f"name column not found in {td.name}, skipping drop_records_with_null_name")
        return gdf

    drop = gdf["name"].isna()
    if not drop.any():
        return gdf

    dropped_count = int(drop.sum())
    logger.info(
        f"dropping {dropped_count} record(s) with null name",
        extra={"dataset": td.name, "release": release_id, "dropped": dropped_count},
    )
    return gdf[~drop].reset_index(drop=True)


def _drop_by_fid(
    gdf: gpd.GeoDataFrame,
    td: ThemeDataset,
    release_id: int,
    expected_dataset: str,
    t50_fids: set[int],
    reason: str,
) -> gpd.GeoDataFrame:
    """Drop records by t50_fid unconditionally.

    Args:
        gdf: GeoDataFrame to filter
        td: Theme dataset metadata
        release_id: Current release ID
        expected_dataset: Expected dataset name (raises if mismatch)
        t50_fids: Set of t50_fid values to drop
        reason: Description of why these records are being dropped (for logging)
    """
    import pandas as pd

    if td.name != expected_dataset:
        raise ValueError(f"fixup for dataset '{expected_dataset}' applied to '{td.name}'")

    fids = pd.to_numeric(gdf["t50_fid"], errors="coerce")
    drop = fids.isin(t50_fids)
    if not drop.any():
        return gdf

    logger.info(
        reason,
        extra={"dataset": td.name, "release": release_id, "dropped": int(drop.sum()), "fids": sorted(t50_fids)},
    )
    return gdf[~drop].reset_index(drop=True)


def drop_small_shingle_polygons(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Drop two degenerate shingle polygons and all split artifacts. BM-2013

    Both are sub-1sqm degenerate polygons:
      8076538: <1sqm, degenerate polygon
      8076539: ~1sqm, degenerate polygon
    """
    target_fids = {8076538, 8076539}

    # Step 1: Split multipart geometries, dropping all artifacts from these FIDs
    gdf = split_multipart_features(gdf, td, release_id, drop_target_fids={float(fid) for fid in target_fids})

    # Step 2: Drop the original records
    return _drop_by_fid(
        gdf,
        td,
        release_id,
        "nz_shingle_polygons_topo_150k",
        target_fids,
        "dropping degenerate shingle polygons and split artifacts",
    )


def drop_small_scrub_polygons(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Drop two degenerate scrub polygons and all split artifacts. BM-2013

    Both are sub-1sqm degenerate polygons:
      5289707: <1sqm, small scrub polygon
      7891010: <1sqm, small scrub polygon

    Note: Larger split artifacts from FIDs 7654148, 100120430 are handled separately
    by split_and_drop_scrub_artifacts.
    """
    target_fids = {5289707, 7891010}

    # Step 1: Split multipart geometries, dropping all artifacts from these FIDs
    gdf = split_multipart_features(gdf, td, release_id, drop_target_fids={float(fid) for fid in target_fids})

    # Step 2: Drop the original records
    return _drop_by_fid(
        gdf,
        td,
        release_id,
        "nz_scrub_polygons_topo_150k",
        target_fids,
        "dropping degenerate scrub polygons and split artifacts",
    )


def split_and_drop_scrub_artifacts(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Split multipart geometries and drop artifacts from target FIDs. BM-2014

    Handles FID 7654148 (nz_scrub_polygons_topo_150k) and FID 100120430
    (nz_scattered_scrub_polygons_topo_150k): when split into multipart, keeps only the main
    (largest) part and drops all smaller parts (typically tiny degenerate artifacts from
    geometry processing).
    """
    return split_multipart_features(gdf, td, release_id, drop_target_fids={7654148.0, 100120430.0})


def drop_railway_multiline_r38(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Drop all records from release 38 of nz_railway_centrelines. BM-2015

    Release 38 (commit 716e88db) contains significant data corruption with multiline geometries
    and other defects. The entire release is considered invalid and is skipped during import.
    All valid data is available in release 39.
    """
    if release_id != 38:
        return gdf

    if td.name != "nz_railway_centrelines":
        raise ValueError(f"fixup for dataset 'nz_railway_centrelines' applied to '{td.name}'")

    logger.info(
        "dropping all records from corrupted release 38",
        extra={"record_count": len(gdf), "release": release_id},
    )
    return gdf.iloc[:0].reset_index(drop=True)


class SourceRef(NamedTuple):
    """The constant half of a provenance record: which target column it explains, and where that
    column's value came from. Only `source_key_value` varies per row.

    Field names are the record's JSON keys.
    """

    table_column: str | None
    """The target column whose value this record accounts for, or `None` for a plain link to the
    source feature."""
    source: str
    """The external system, e.g. `linz_aims`."""
    source_key_name: str
    """What that system calls the key, e.g. `road_id`."""
    source_table: str
    """The table within that system, e.g. `roads`."""
    source_column: str
    """The column within that table the value was read from."""
    source_updated_at: str | None = None
    """RFC 3339 UTC text, or `None` to stamp both timestamps from the feature's own last-modified
    (`updated_at`) - see `_build_source_metadata`. Set this only when a ref needs a different stamp,
    e.g. build-time wall-clock for a source that carries no per-record update time of its own."""
    imported_at: str | None = None
    """As `source_updated_at`; the two are independent so a ref can set one without the other."""


ROAD_NAME_FROM_AIMS = SourceRef(
    table_column="name",
    source="linz_aims",
    source_key_name="road_id",
    source_table="roads",
    source_column="name",
)

ROAD_SUFI_UNSET = 0
"""`rna_sufi`'s "no AIMS road" sentinel. Never null in any release 30-66, always 0 - so this rather
than a null check is what separates a road whose name came from AIMS from one that has no link."""

GAZ_FEATID_UNSET = 0
"""The gazetteer lookup's "no gazetteer feature" sentinel: a joined key of 0 means the lookup matched
no NZGB feature, so it links nowhere - distinct from a real positive `feat_id`. Without this a
nameless row holding the sentinel would keep a plain link to a feature `0` that does not exist."""


def _rfc3339(moment: datetime) -> str:
    """`moment` as RFC 3339 UTC text (second precision, `Z` suffix) - the one timestamp shape every
    provenance record uses, whether stamped from a release date or the build's wall clock."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _build_source_metadata(
    gdf: gpd.GeoDataFrame,
    td: ThemeDataset,
    release_id: int,
    dataset: str,
    ref: SourceRef,
    unset_key: int | None = None,
    numeric_key: bool = True,
) -> gpd.GeoDataFrame:
    """Rewrite `metadata` from the raw external keys it is carrying into provenance records.

    A one-element JSON array of the shape the Postgres loader builds with `jsonb_build_array`.
    `metadata` is typed `string` in the theme schemas, so this is JSON *text*; the cast to `jsonb`
    happens downstream.

    **The column is its own input.** `normalize_fields` rebuilds the frame from the mapping alone,
    dropping every unmapped source column, and fixups run after it - so a fixup cannot reach the
    key column directly, and the key cannot be mapped to a column of its own.
    Instead, the config maps it *into* `metadata`:

        metadata: {source: $rna_sufi, fixup: true}

    and this rewrites those raw values into the finished records.

    `unset_key` is the source's "no link" sentinel, if it has one; rows holding it get NULL
    `metadata` rather than a record asserting a link to a row that does not exist. A NULL key is
    always treated as unset.

    A row whose looked-up value (`ref.table_column`) came back null has no value to explain, so it
    keeps a plain link (`table_column=None`) carrying just the key rather than being dropped - a
    keyed row is never lost for lacking a value, so e.g. a road with a sufi but no name retains its
    AIMS link for a name to be matched from addressing later.

    `dataset` names what the wiring was checked against, as in `_drop_listed_empty`: pointed at
    another dataset this would silently overwrite that dataset's `metadata` instead of failing.

    Keys are numeric by default (`road_id` and NZGB's `feat_id` both are); pass `numeric_key=False`
    for a text key such as a feature UUID.
    """
    import json

    import pandas as pd

    if td.name != dataset:
        raise ValueError(f"fixup for dataset '{dataset}' applied to '{td.name}'")

    # Each record's timestamps come from the feature's own last-modified (`updated_at`) or created_at if updated_at is missing.
    needs_feature_stamp = ref.source_updated_at is None or ref.imported_at is None
    if needs_feature_stamp:
        raw_stamps = gdf["updated_at"].fillna(gdf["created_at"])
        canonical = {raw: _rfc3339(datetime.fromisoformat(raw)) for raw in raw_stamps.dropna().unique().tolist()}
        row_stamp = raw_stamps.map(canonical)
    else:
        row_stamp = pd.Series("", index=gdf.index)  # unused; the ref carries both stamps

    key: pd.Series
    if numeric_key:
        # Not `errors="coerce"`: a non-numeric column here means the config wired something other
        # than the key column into `metadata`, which should fail rather than quietly produce an
        # all-null one.
        key = pd.to_numeric(gdf["metadata"]).astype("Int32", errors="raise")
    else:
        key = gdf["metadata"].astype("string")
    has_key = key.notna() if unset_key is None else key.notna() & (key != unset_key)
    has_value = pd.Series(True, index=gdf.index) if ref.table_column is None else gdf[ref.table_column].notna()

    # A keyed row whose looked-up value is present gets a full record explaining where that value
    # came from. A keyed row whose value is absent has nothing to explain, so it keeps a plain link
    # (`table_column` cleared) that still carries the key - a keyed row (a road with a sufi but no
    # name, a gazetteer feature whose name is null) is never silently dropped.
    valued = has_key & has_value
    linked = has_key & ~has_value

    def record(ref_variant: SourceRef, key_value: int | str, stamp: str) -> str:
        # sort_keys/separators so the same key always serialises to the same bytes - two runs that
        # differ only in dict ordering would read as a changed feature to kart.
        return json.dumps(
            [
                {
                    **ref_variant._asdict(),
                    "source_key_value": key_value,
                    "source_updated_at": ref_variant.source_updated_at or stamp,
                    "imported_at": ref_variant.imported_at or stamp,
                }
            ],
            sort_keys=True,
            separators=(",", ":"),
        )

    # Built per distinct (key, stamp), not per row: one external record still covers every feature
    # that shares a key AND a last-modified - the common case, a sufi repeating across roads last
    # changed in the same release. The plain-link rows reuse the ref with `table_column` cleared;
    # `valued` and `linked` are disjoint.
    metadata = pd.Series(pd.NA, index=gdf.index, dtype="string")
    for mask, ref_variant in ((valued, ref), (linked, ref._replace(table_column=None))):
        if not mask.any():
            continue
        masked_keys = key[mask]
        masked_stamps = row_stamp[mask]
        cache: dict[tuple[object, object], str] = {}

        def render(key_value: object, stamp: object, _ref: SourceRef = ref_variant, _cache=cache) -> str:
            cached = _cache.get((key_value, stamp))
            if cached is None:
                cached = record(_ref, key_value, stamp)  # type: ignore[arg-type]
                _cache[(key_value, stamp)] = cached
            return cached

        metadata[mask] = pd.Series(
            [render(k, s) for k, s in zip(masked_keys.tolist(), masked_stamps.tolist(), strict=True)],
            index=masked_keys.index,
            dtype="string",
        )

    logger.info(
        "built source metadata",
        extra={
            "dataset": td.name,
            "release": release_id,
            "source": ref.source,
            "valued": int(valued.sum()),
            "linked_without_value": int(linked.sum()),
            "unlinked": int((~has_key).sum()),
        },
    )

    gdf = gdf.copy()
    gdf["metadata"] = metadata
    return gdf


def build_road_metadata(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Record that `nz_road_centrelines`' `name` came from LINZ AIMS, keyed by `rna_sufi`."""
    return _build_source_metadata(
        gdf, td, release_id, "nz_road_centrelines", ROAD_NAME_FROM_AIMS, unset_key=ROAD_SUFI_UNSET
    )


def build_nzgb_metadata(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Record that a dataset's `name` came from the NZGB gazetteer, keyed by its lookup's key column.

    Generic across every dataset wired the way `nz_canal_polygons_topo_150k` is - a gazetteer
    lookup joined in, its name column mapped to `name`, and its key column mapped into `metadata`:

        name: $<lookup>.name
        metadata: {source: $<lookup>.<key column>, fixup: true}
        joins:
          - lookup: <lookup>
            left_on: t50_fid
        fixups:
          - fn: build_nzgb_metadata

    The lookup name, its key column, and its source dataset are all read off `td` and the theme's
    `lookups:`, so a new dataset needs none of the Python above - just that same wiring. A dataset
    whose gazetteer-sourced value lands somewhere other than `name` needs its own `SourceRef` and a
    direct `_build_source_metadata` call instead (see `build_road_metadata`).

    Both timestamps are stamped at build time rather than from the release date, unlike
    `build_road_metadata` - the gazetteer lookup carries no per-record update time of its own, so
    "when this ref was built" is the closest available proxy. Unlike a release-dated ref, this is
    not byte-stable: rebuilding the same release later reproduces different bytes for every row.
    """
    lookup, _ = _metadata_lookup(td, "build_nzgb_metadata")

    name_source = td.field_specs()["name"].source
    if name_source not in (f"${lookup.name}.name", "$"):
        raise ValueError(
            f"{td.name}: `name` must be mapped as '${lookup.name}.name' (from the gazetteer lookup) "
            f"or '$' (the source name the gazetteer mirrors) to match the `metadata` lookup "
            f"'{lookup.name}', got {name_source!r}"
        )

    build_stamp = _rfc3339(datetime.now(UTC))

    ref = SourceRef(
        table_column="name",
        source="nzgb_gazetteer",
        source_key_name="feat_id",
        source_table="nzgb_gaz",
        source_column="name",
        source_updated_at=build_stamp,
        imported_at=build_stamp,
    )
    return _build_source_metadata(gdf, td, release_id, td.name, ref, unset_key=GAZ_FEATID_UNSET)


def _metadata_lookup(td: ThemeDataset, fixup: str) -> tuple[Lookup, str]:
    """The lookup and key column that `metadata` is mapped from, as `$<lookup>.<key column>`."""
    from .config import LOOKUP_MAP

    metadata_source = td.field_specs()["metadata"].source
    is_lookup_ref = isinstance(metadata_source, str) and metadata_source.startswith("$")
    lookup_name, sep, key_column = metadata_source[1:].partition(".") if is_lookup_ref else ("", "", "")
    if not sep or not key_column:
        raise ValueError(
            f"{td.name}: `metadata` must be mapped as '$<lookup>.<key column>' for {fixup}, got {metadata_source!r}"
        )

    lookup = LOOKUP_MAP.get(lookup_name)
    if lookup is None:
        raise ValueError(f"{td.name}: `metadata` references unknown lookup '{lookup_name}'")
    return lookup, key_column


def build_carto_symbol_metadata(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Link a carto symbol to the feature it annotates, keyed by that feature's UUID.

        metadata: {source: $<lookup>.id, fixup: true}
        fixups:
          - fn: build_carto_symbol_metadata

    A plain link (`table_column` null), since the symbol copies no value from the feature. `source`
    is the repo the linked feature lives in, e.g. `topographic-contour-data` ->
    `topographic_contour_data`: the lookup's source repo, or for a theme lookup that theme's target
    repo. Stamped at build time like `build_nzgb_metadata`, so not byte-stable across rebuilds.
    """
    from .config import get_theme_by_name

    lookup, key_column = _metadata_lookup(td, "build_carto_symbol_metadata")
    if lookup.theme is not None:
        repo, table = get_theme_by_name(lookup.theme).target_repo, lookup.theme
    else:
        assert lookup.source is not None  # a lookup has exactly one of `source` or `theme`
        repo, table = lookup.source.url.rsplit("/", 1)[-1], lookup.source.dataset or lookup.name

    build_stamp = _rfc3339(datetime.now(UTC))
    ref = SourceRef(
        table_column=None,
        source=repo.replace("-", "_"),
        source_key_name=key_column,
        source_table=table,
        source_column=key_column,
        source_updated_at=build_stamp,
        imported_at=build_stamp,
    )
    return _build_source_metadata(gdf, td, release_id, td.name, ref, numeric_key=False)


def _split_id(parent_id: str, dataset_name: str, parent_fid, part_index: int) -> str:
    """Deterministic UUIDv7 for a part that has no source fid.

    Reuses the parent's 48-bit timestamp prefix (so the derived record sorts with the feature it
    came from) and hashes a key that cannot collide with a key from the lifecycle.
    """
    import uuid

    from .uuid7 import reproducable_uuid7_text

    try:
        timestamp_ms = int(uuid.UUID(str(parent_id)).hex[:12], 16)
    except ValueError:
        timestamp_ms = 0
    return str(reproducable_uuid7_text(timestamp_ms, f"{dataset_name}:{parent_fid}:part{part_index}"))


def split_multipart_features(
    gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int, drop_target_fids: set | None = None
) -> gpd.GeoDataFrame:
    """Explode multipart geometries into one record per part.

    The largest part stays on the original row (keeping its id, `t50_fid` and attributes); the
    remaining parts are appended as new records carrying the same attributes but a null `t50_fid`
    and a derived id. Single-part features are untouched, so a layer with no splits comes back
    unchanged.

    If `drop_target_fids` is provided, smaller parts from those FIDs are dropped (keeping only
    the main part). Used to remove multipart artifacts while splitting.
    """
    import geopandas as gpd_
    import pandas as pd

    multipart = gdf.geometry.geom_type.isin(("MultiPolygon", "MultiLineString", "MultiPoint"))
    if not multipart.any():
        return gdf

    gdf = gdf.reset_index(drop=True)
    extra_rows = []

    for position in gdf.index[multipart.to_numpy()]:
        row = gdf.loc[position]
        parts = sorted(row.geometry.geoms, key=lambda part: part.area or part.length, reverse=True)
        parent_fid = row["t50_fid"] if "t50_fid" in gdf.columns else None

        # The largest part keeps the source feature's identity.
        gdf.at[position, "geometry"] = parts[0]

        # Skip smaller parts if this is a target FID to drop artifacts from
        if drop_target_fids and parent_fid in drop_target_fids:
            logger.info(
                "split multipart feature (dropping artifacts)",
                extra={
                    "dataset": td.name,
                    "release": release_id,
                    "t50_fid": None if parent_fid is None or pd.isna(parent_fid) else int(parent_fid),
                    "parts": len(parts),
                    "kept": float(parts[0].area or parts[0].length),
                    "dropped": len(parts) - 1,
                },
            )
            continue

        # Smaller parts are added as new records with null t50_fid (split artifact marker)
        for part_index, part in enumerate(parts[1:], start=1):
            new_row = row.copy()
            new_row["geometry"] = part
            new_row["id"] = _split_id(row["id"], td.name, parent_fid, part_index)
            if "t50_fid" in gdf.columns:
                new_row["t50_fid"] = pd.NA
            extra_rows.append(new_row)

        logger.info(
            "split multipart feature",
            extra={
                "dataset": td.name,
                "release": release_id,
                "t50_fid": None if parent_fid is None or pd.isna(parent_fid) else int(parent_fid),
                "parts": len(parts),
                "kept": float(parts[0].area or parts[0].length),
                "split_off": [float(p.area or p.length) for p in parts[1:]],
            },
        )

    if not extra_rows:
        return gdf

    added = gpd_.GeoDataFrame(extra_rows, columns=gdf.columns, crs=gdf.crs).set_geometry("geometry")
    out = pd.concat([gdf, added], ignore_index=True)
    return gpd_.GeoDataFrame(out, geometry="geometry", crs=gdf.crs)


def promote_to_multi(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Wrap single-part geometries in their multi-part type, e.g. LineString -> MultiLineString.

    The output layer's geometry type is inferred from the data, so a layer whose features are all
    single-part gets written as LineString even when it should be MultiLineString. Multi-part and
    null/empty geometries are left as they are. The opposite of `split_multipart_features`.
    """
    from shapely.geometry import MultiLineString, MultiPoint, MultiPolygon

    multi_types = {"Point": MultiPoint, "LineString": MultiLineString, "Polygon": MultiPolygon}

    def promote(geometry):
        if geometry is None or geometry.is_empty or geometry.geom_type not in multi_types:
            return geometry
        return multi_types[geometry.geom_type]([geometry])

    gdf.geometry = gdf.geometry.apply(promote)
    return gdf


def carto_text_split_zig_zag(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Split a multiline label's zig-zag baseline into one part per text line.

    The source chains a multiline label's baselines into one LineString: p0->p1 is line 1,
    p1->p2 jumps back to the start of line 2, p2->p3 is line 2, and so on. QGIS
    (SplitLabelTextLinesOverParts) needs one part per line, so pair the points: [p0,p1], [p2,p3].

    Only labels with a newline are touched (curved single-line labels can have the same shape),
    and only when every pair runs the same way as the first; anything else is left as it is.
    """
    from shapely.geometry import MultiLineString

    def split(geometry, text):
        if geometry is None or geometry.geom_type != "LineString" or not isinstance(text, str) or "\n" not in text:
            return geometry
        points = list(geometry.coords)
        if len(points) < 4 or len(points) % 2:
            return geometry
        pairs = [points[i : i + 2] for i in range(0, len(points), 2)]
        (ax, ay), (bx, by) = pairs[0]
        if any((q[0] - p[0]) * (bx - ax) + (q[1] - p[1]) * (by - ay) <= 0 for p, q in pairs):
            return geometry
        return MultiLineString(pairs)

    split_geometry = [split(geometry, text) for geometry, text in zip(gdf.geometry, gdf["text_string"], strict=True)]
    split_count = sum(new is not old for new, old in zip(split_geometry, gdf.geometry, strict=True))
    logger.info("split zig-zag labels", extra={"dataset": td.name, "release": release_id, "split": split_count})
    gdf.geometry = split_geometry
    return gdf


class LineAnchor(NamedTuple):
    """How a line of text is positioned on its baseline.

    QGIS pins the text to one spot on the baseline:
    - `label_anchor` is where that spot is: 0.0 the start of the baseline, 0.5 the middle, 1.0 the end.
    - `text_anchor` is which part of the text sits on that spot: its "start", "center" or "end".

    For example, (0.5, "center") puts the middle of the text on the middle of the baseline: centred.
    """

    label_anchor: float
    text_anchor: str


ALIGN_LEFT = LineAnchor(0.0, "start")  # text starts at the start of the baseline
ALIGN_CENTRE = LineAnchor(0.5, "center")  # middle of the text on the middle of the baseline
ALIGN_RIGHT = LineAnchor(1.0, "end")  # text ends at the end of the baseline
# Middle of the text on the start of the baseline. Codes 4-6 don't follow the left/centre/right pattern:
# when the analysis compared each option with the printed map, only this one matched (BM-1884).
ALIGN_CENTRE_ON_START = LineAnchor(0.0, "center")

CARTO_TEXT_MULTILINE_ALIGNMENT: dict[int, LineAnchor] = {
    **dict.fromkeys((1, 2, 3, 31, 32, 33), ALIGN_LEFT),
    **dict.fromkeys((34, 35, 36, 54, 3534), ALIGN_CENTRE),
    **dict.fromkeys((37, 38), ALIGN_RIGHT),
    **dict.fromkeys((4, 5, 6), ALIGN_CENTRE_ON_START),
}
"""Multiline alignment by `text_placement` code. Codes not listed are centred."""


def carto_text_multiline_alignment(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Align each line of a split multiline label within its baseline, with no stretching.

    Every baseline of a multiline label is as wide as the whole text block, so the stretch modes from
    carto_text_styling spread short lines across the box or squeeze the word gaps of long ones.
    Clear `char_place` and pin each line by its `text_placement` code instead.

    Runs after carto_text_split_zig_zag and only touches labels it split (multi-part geometry), so a
    multiline label whose baseline could not be split keeps its styling.
    """
    import pandas as pd

    def is_split(geometry) -> bool:
        return geometry is not None and geometry.geom_type == "MultiLineString" and len(geometry.geoms) > 1

    split = gdf.geometry.apply(is_split)
    codes = pd.to_numeric(gdf.loc[split, "text_placement"], errors="coerce")
    anchors = [CARTO_TEXT_MULTILINE_ALIGNMENT.get(code, ALIGN_CENTRE) for code in codes]

    gdf.loc[split, "char_place"] = pd.NA
    gdf.loc[split, "label_anchor"] = [anchor.label_anchor for anchor in anchors]
    gdf.loc[split, "text_anchor"] = [anchor.text_anchor for anchor in anchors]

    logger.info(
        "align multiline labels", extra={"dataset": td.name, "release": release_id, "aligned": int(split.sum())}
    )
    return gdf


def polygonize_boundaries(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Rebuild areas from boundary linework, e.g. LAMPS `site_bdy`."""
    import geopandas as gpd_
    from shapely import distance, line_interpolate_point, polygonize_full, unary_union

    if gdf.empty:
        return gdf

    noded = unary_union(gdf.geometry.to_numpy())
    polygons, cuts, dangles, invalid = polygonize_full([noded])
    if not (cuts.is_empty and dangles.is_empty and invalid.is_empty):
        raise ValueError(f"{td.name}: boundary linework does not close into polygons in release {release_id}")

    # A piece belongs to the polygon whose outline it lies on, judged at its midpoint; the tolerance
    # absorbs the 1e-8 degree precision grid the frame is already snapped to.
    tolerance = 1e-7
    midpoints = line_interpolate_point(gdf.geometry.to_numpy(), 0.5, normalized=True)
    rows = []
    for polygon in polygons.geoms:
        on_boundary = gdf[distance(midpoints, polygon.boundary) < tolerance]
        if on_boundary.empty:
            raise ValueError(f"{td.name}: polygonized area has no source boundary in release {release_id}")
        row = on_boundary.sort_values("id").iloc[0].copy()
        row["geometry"] = polygon
        rows.append(row)

    logger.info(
        "polygonize boundaries",
        extra={"dataset": td.name, "release": release_id, "lines": len(gdf), "polygons": len(rows)},
    )
    return gpd_.GeoDataFrame(rows, columns=gdf.columns, crs=gdf.crs).set_geometry("geometry").reset_index(drop=True)


def drop_degenerate_tracks(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Drop the zero-length nz_track_centrelines features."""
    return _drop_listed_empty(
        gdf,
        td,
        "nz_track_centrelines",
        {
            7708693,
            8118480,
            8337121,
            8337123,
            8337124,
            8337127,
            8337128,
            8337131,
            8337324,
            8337326,
            8337327,
            8337329,
            8337330,
            8337331,
            8494016,
            8494018,
            8511453,
            8511454,
            8511455,
            8511457,
            8511468,
            8511469,
            8532815,
            8532817,
            8532818,
            8532821,
            8532822,
            8532824,
            8532825,
        },
    )


def orientation_radians_to_degrees(radians: pd.Series) -> pd.Series:
    """Convert a LAMPS orientation (radians, counter-clockwise from east) to integer degrees
    clockwise from east - the `nztopo50_carto_symbol` convention. NULL/NaN stays NULL."""
    import numpy as np
    import pandas as pd

    rad = pd.to_numeric(pd.Series(radians), errors="coerce")
    bearing = 90 - np.degrees(rad)
    return (np.round(bearing - 90) % 360).astype("Int32")


def orientation_degrees(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Convert `orientation` from the source radians to integer degrees clockwise from east, so
    point symbols rotate the same way as `nztopo50_carto_symbol`. The topo source stores the angle
    in radians; NULL (drawn unrotated) stays NULL."""
    if "orientation" not in gdf.columns:
        return gdf

    gdf = gdf.copy()
    gdf["orientation"] = orientation_radians_to_degrees(gdf["orientation"])
    logger.info(
        "orientation_degrees",
        extra={
            "dataset": td.name,
            "release": release_id,
            "converted": int(gdf["orientation"].notna().sum()),
        },
    )
    return gdf


def contour_number(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """LAMPS orientation is contour tangent in radians, counter-clockwise from east.

    LAMPS cont_rota is perpendicular to the contour and points downhill."""
    import numpy as np

    # Where downhill sits on the far side of the contour, turn the label 180 degrees so the digits
    # stay upright. `cont_rota` and this bearing are both degrees clockwise from north.
    bearing = 90 - np.degrees(gdf["orientation"])
    flip = ((gdf["cont_rota"] - bearing) % 360) > 180
    radians = gdf["orientation"] + np.where(flip, np.pi, 0.0)
    gdf["orientation"] = orientation_radians_to_degrees(radians)

    gdf = gdf.drop(columns="cont_rota")

    gdf["label"] = gdf["label"].astype("Int64").astype("string")
    return gdf


CONTOUR_INDEX_INTERVAL = 100
"""Every contour whose elevation is a multiple of this (in metres, 0 included) is an index contour."""


def contour_type(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Set contour `type` and `subtype` from the source `designated`, `nat_form` and elevation (BM-1916).

    `type`, in order of precedence:
      - `supplementary` where `designated` is `supplementary`
      - `index` where the elevation is a multiple of 100 m
      - `intermediate` otherwise

    `subtype` is `depression` wherever `nat_form` is `depression`.

    The helper columns `designated` and `nat_form` are dropped. Any value other than the expected
    one (or null) fails the import, so a new source value is never silently mapped to `intermediate`.
    """
    import numpy as np
    import pandas as pd

    designated = gdf["designated"].astype("string")
    nat_form = gdf["nat_form"].astype("string")
    unexpected = {
        "designated": sorted(set(designated.dropna()) - {"supplementary"}),
        "nat_form": sorted(set(nat_form.dropna()) - {"depression"}),
    }
    unexpected = {col: values for col, values in unexpected.items() if values}
    if unexpected:
        raise ValueError(f"contour_type: unexpected source values in {td.name} release {release_id}: {unexpected}")

    supplementary = designated.eq("supplementary").fillna(False).to_numpy(dtype=bool)
    depression = nat_form.eq("depression").fillna(False).to_numpy(dtype=bool)
    index = gdf["elevation"].mod(CONTOUR_INDEX_INTERVAL).eq(0).fillna(False).to_numpy(dtype=bool)

    gdf["type"] = np.select([supplementary, index], ["supplementary", "index"], default="intermediate")
    gdf["subtype"] = pd.Series("depression", index=gdf.index, dtype="string").where(depression)
    gdf = gdf.drop(columns=["designated", "nat_form"])

    logger.info(
        "contour_type",
        extra={
            "dataset": td.name,
            "release": release_id,
            "type": gdf["type"].value_counts().to_dict(),
            "subtype_depression": int(gdf["subtype"].notna().sum()),
        },
    )
    return gdf


CARTO_TEXT_COLOUR: dict[int, str] = {9: "black", 5: "warm_red", 6: "process_blue"}
CARTO_TEXT_COLOUR_DEFAULT = "black"
"""`text_colour` integer code -> `colour` enum. Legacy decoded any other code to black."""

CARTO_TEXT_FONT = "Nimbus Sans LINZ"
CARTO_TEXT_STYLE: dict[str, str] = {
    "ATTriumMou-Regular": "Regular",
    "ATTriumMou-Cond": "Narrow",
    "ATTriumMou-CondBold": "Narrow Bold",
    "ATTriumMou-CondItalic": "Narrow Italic",
    "ATTriumMou-Italic": "Italic",
    "ATTrium-Italic": "Regular",
    "Courier Bold Oblique": "Regular",
}
"""mapping from source `text_font` values to `style` enum."""


def _carto_text_key(bend, height, place, style, colour):
    """Join the five key columns into one string, e.g. `0|67.0000|31|Narrow|black` for looks up mapping from csv file."""
    import pandas as pd

    def as_text(series, decimals):
        return series.astype("Float64").map(lambda v: f"{v:.{decimals}f}" if pd.notna(v) else pd.NA).astype("string")

    parts = [
        as_text(bend, 0),
        as_text(height, 4),
        as_text(place, 0),
        style.astype("string"),
        colour.astype("string"),
    ]

    key = parts[0]
    for part in parts[1:]:
        key = key.str.cat(part, sep="|", na_rep="\x00")
    return key


# Columns filled from the carto_text_styling table split by output dtype.
_CARTO_TEXT_STRING_FIELDS = ("placement", "text_anchor", "char_place")
_CARTO_TEXT_NUMBER_FIELDS = ("size", "offset", "label_anchor", "char_distance", "word_distance")
_CARTO_TEXT_KEY_INPUTS = ("text_bend", "text_height", "text_placement", "text_colour", "text_font")


@cache
def _carto_text_styling_table():
    """Read the carto_text_styling table from the carto_text_styling.csv file and prepare it for lookups."""
    import pandas as pd

    from .config import CONFIG_DIR_CARTO_TEXT_STYLING

    df = pd.read_csv(CONFIG_DIR_CARTO_TEXT_STYLING)
    for column in _CARTO_TEXT_STRING_FIELDS + ("style", "colour"):
        df[column] = df[column].astype("string").str.strip()
    for column in _CARTO_TEXT_NUMBER_FIELDS:
        df[column] = pd.to_numeric(df[column]).astype("Float64")
    df["key"] = _carto_text_key(df["text_bend"], df["text_height"], df["text_placement"], df["style"], df["colour"])
    if df["key"].duplicated().any():
        raise ValueError("carto_text_styling.csv has duplicate composite keys")
    return df.set_index("key")


def carto_text_styling(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Fill the cartographic styling fields for carto_text based on the mapping from carto_text_styling.csv."""
    import pandas as pd

    missing = set(_CARTO_TEXT_KEY_INPUTS) - set(gdf.columns)
    if missing:
        raise ValueError(f"carto_text_styling needs columns {sorted(missing)}, absent from '{td.name}'")

    table = _carto_text_styling_table()

    colour = gdf["text_colour"].map(CARTO_TEXT_COLOUR).astype("string").fillna(CARTO_TEXT_COLOUR_DEFAULT)
    style = gdf["text_font"].map(CARTO_TEXT_STYLE).astype("string")
    key = _carto_text_key(gdf["text_bend"], gdf["text_height"], gdf["text_placement"], style, colour)
    matched = key.isin(table.index)

    gdf = gdf.copy()
    gdf["colour"] = colour.where(matched)
    gdf["style"] = style.where(matched)
    gdf["font"] = pd.Series(CARTO_TEXT_FONT, index=gdf.index, dtype="string").where(matched)
    for column in _CARTO_TEXT_STRING_FIELDS:
        gdf[column] = key.map(table[column]).astype("string")
    for column in _CARTO_TEXT_NUMBER_FIELDS:
        gdf[column] = pd.to_numeric(key.map(table[column]), errors="coerce").astype("Float64")

    logger.info(
        "carto_text_styling",
        extra={"dataset": td.name, "release": release_id, "matched": int(matched.sum()), "total": len(gdf)},
    )
    return gdf


def _create_example_point_ids_lookup(release_id: int) -> gpd.GeoDataFrame:
    """
    Create lookup table combining trig_point and geographic_name with spatial coordinates.

    Generates lookups.example_point_ids table with geometry transformed to EPSG:2193 (NZTM),
    enabling proximity-based matching for ambiguous place names. Combines both trig_point
    and geographic_name sources via UNION.
    """
    import geopandas as gpd_
    import pandas as pd

    from .assets.transform import read_transform
    from .config import TRANSFORM_SUFFIX, WORKING_TRANSFORM_DIR, get_theme_by_name

    def read_theme(theme_name: str):
        release_dir = WORKING_TRANSFORM_DIR / f"release_{release_id}"
        for dataset in get_theme_by_name(theme_name).datasets:
            yield read_transform(release_dir / f"{dataset.name}{TRANSFORM_SUFFIX}")

    example_ids: set[str] = set()
    for map_sheet in read_theme("nztopo50_map_sheet"):
        example_ids.update(map_sheet["example_point_id"].dropna().astype("string"))

    named = []
    for theme_name, name_column in (("trig_point", "code"), ("geographic_name", "name")):
        for frame in read_theme(theme_name):
            point = frame[["id", name_column, "geometry"]].rename(columns={name_column: "name"})
            named.append(point.to_crs("EPSG:2193"))

    points = gpd_.GeoDataFrame(pd.concat(named, ignore_index=True), geometry="geometry", crs="EPSG:2193")
    points["id"] = points["id"].astype("string")
    points = points[points["id"].isin(example_ids)].dropna(subset=["name"])
    return points.reset_index(drop=True)


def _link_example_points(
    labels: pd.Series,
    label_geometry: gpd.GeoSeries,
    points: gpd.GeoDataFrame,
    max_distance: float = 200.0,
) -> tuple[list[str | None], list[dict]]:
    """Link each label to its nearest example point of the same name.

    Returns the linked point id per label (None if unlinked), and a list of match dictionaries.
    """
    labels_per_name = labels.value_counts()

    linked: list[str | None] = []
    matches: list[dict] = []
    for index, (name, label_geom) in enumerate(zip(labels, label_geometry, strict=True)):
        candidates = points[points["name"] == name]
        if candidates.empty:
            linked.append(None)
            continue

        # Distance from this label to every example point sharing its name
        distances = candidates.distance(label_geom)
        nearest = distances.idxmin()
        distance = float(distances[nearest])
        nearest_id = str(candidates.at[nearest, "id"])

        # keep the link if only one match, or the nearest is within the max distance
        keep = labels_per_name[name] == 1 or distance <= max_distance
        linked.append(nearest_id if keep else None)

        matches.append(
            {
                "label_index": index,
                "name": name,
                "labels_with_name": int(labels_per_name[name]),
                "candidate_points": len(candidates),
                "nearest_id": nearest_id,
                "distance_m": round(distance, 1),
                "linked": keep,
            }
        )
    return linked, matches


def carto_text_example_point_id(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Set `example_point_id` on each carto_text label to the example point it renders.

    A map sheet highlights one example point by the id of the label drawing it. A label naming a
    unique example point links at any distance; a shared name links to the nearest within 200 m.
    A label still printing a name the gazetteer has since renamed matches under the new name.
    """
    import pandas as pd

    points = _create_example_point_ids_lookup(release_id)
    known_names = set(points["name"])
    labels = gdf["full_text"].map(lambda text: gazetteer_name(text, known_names))
    label_geometry = gdf.geometry.to_crs("EPSG:2193")

    linked, matches = _link_example_points(labels, label_geometry, points)

    gdf = gdf.copy()
    gdf["example_point_id"] = pd.Series(linked, index=gdf.index, dtype="string")

    logger.info(
        "carto_text_example_point_id",
        extra={
            "dataset": td.name,
            "release": release_id,
            "matched": sum(point_id is not None for point_id in linked),
            "total": len(gdf),
        },
    )
    # Every name match and the distance behind its link/reject, for debugging the output.
    logger.debug("carto_text_example_point_matches", extra={"dataset": td.name, "matches": matches})
    return gdf


def _grid_values(low: float, high: float, interval: float) -> list[float]:
    """Grid line positions covering ``low``..``high``, snapped outward to whole intervals."""
    import math

    first = math.floor(low / interval)
    last = math.ceil(high / interval)
    return [(first + i) * interval for i in range(last - first + 1)]


def _grid_line(value: float, along_x: bool, low: float, high: float, vertices: int):
    """One grid line of ``vertices`` evenly spaced points, always wound low to high: along x holding
    y ``value`` when ``along_x``, else along y holding x ``value``."""
    from shapely.geometry import LineString

    span = [low + (high - low) * i / (vertices - 1) for i in range(vertices)]
    if along_x:
        return LineString([(s, value) for s in span])
    return LineString([(value, s) for s in span])


def _generate_grid_features(
    gdf: gpd.GeoDataFrame,
    td: ThemeDataset,
    release_id: int,
    *,
    bounds: tuple[float, float, float, float],
    directions: tuple[str, str],
    interval: float,
    crs: str,
    vertices: int,
    margin: int = 0,
) -> gpd.GeoDataFrame:
    """Create grid with lines for a map sheet.

    ``bounds`` is the extent to rule, as ``(minx, miny, maxx, maxy)`` already in ``crs`` units, and
    ``directions`` labels the two line families, as (along x, along y).
    Lines are ruled every ``interval`` units of ``crs``, each drawn with ``vertices``
    evenly spaced points so it follows the curve of the grid once reprojected.
    """
    import geopandas as gpd_

    from .uuid7 import reproducable_uuid7_text

    minx, miny, maxx, maxy = bounds
    pad = margin * interval
    minx, miny, maxx, maxy = minx - pad, miny - pad, maxx + pad, maxy + pad
    xs = _grid_values(minx, maxx, interval)
    ys = _grid_values(miny, maxy, interval)
    along_x, along_y = directions

    # Lines run edge to edge of the snapped extent, so every sheet is ruled corner to corner.
    lines = [(along_x, value, _grid_line(value, True, xs[0], xs[-1], vertices)) for value in ys]
    lines += [(along_y, value, _grid_line(value, False, ys[0], ys[-1], vertices)) for value in xs]

    # IDs are a pure function of the line itself based on the earliest release timestamp (release 30)
    base_time = datetime(2015, 11, 19, 2, 33, 32, tzinfo=UTC)
    base_timestamp = int(base_time.timestamp() * 1000)
    ids = [
        str(reproducable_uuid7_text(base_timestamp, f"{td.name}:{direction}:{value:.9f}"))
        for direction, value, _ in lines
    ]

    logger.info(
        "generate_grid_features",
        extra={
            "dataset": td.name,
            "release": release_id,
            "lines": len(lines),
            "extent": [minx, miny, maxx, maxy],
        },
    )

    geoms = gpd_.GeoSeries([geom for _, _, geom in lines], crs=crs)
    if gdf.crs is not None:
        geoms = geoms.to_crs(gdf.crs)
    # This frame replaces the source rows, so it carries its own lifecycle columns rather than the
    # pipeline's (which belong to the borrowed source). Pinned to the same release 30 time as the ids.
    created_at = base_time.isoformat()
    return gpd_.GeoDataFrame(
        {
            "id": ids,
            "created_at": [created_at] * len(lines),
            "updated_at": [created_at] * len(lines),
            "direction": [direction for direction, _, _ in lines],
            "value": [value for _, value, _ in lines],
            "metadata": [None] * len(lines),
        },
        geometry=geoms.reset_index(drop=True),
        crs=geoms.crs,
    )


def generate_nztm_grid_features(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Rule the nztopo50_grid: 1 km lines in NZTM2000, straight in projection so two points are sufficient"""
    return _generate_grid_features(
        gdf,
        td,
        release_id,
        bounds=(1_084_000, 4_722_000, 2_092_000, 6_234_000),
        directions=("easting", "northing"),
        interval=1_000,
        crs="EPSG:2193",
        vertices=2,
        margin=1,
    )


def generate_dms_grid_features(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Rule the nztopo50_dms_grid: one arcminute lines in WGS84, 1000 vertices so they stay curved when reprojected into NZTM2000."""
    return _generate_grid_features(
        gdf,
        td,
        release_id,
        bounds=(166, -48, 180, -34),
        directions=("longitude", "latitude"),
        interval=1.0 / 60.0,
        crs="EPSG:4326",
        vertices=1_001,
        margin=0,
    )


def generate_sea_polygon(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Derive the moana (sea) polygons for the water layer from coastline and islands.
    Runs the existing data-prep scripts: the coastline_polygon.py and sea_polygon.py
    Produce same sea polygons into water layer
    """
    import tempfile
    from pathlib import Path

    import geopandas as gpd_
    import pandas as pd
    from data_prep import coastline_polygon, sea_polygon
    from data_prep.parquet_utils import NZGD2000

    from .assets.transform import read_transform
    from .config import TRANSFORM_SUFFIX, WORKING_TRANSFORM_DIR, get_theme_by_name

    release_dir = WORKING_TRANSFORM_DIR / f"release_{release_id}"

    def read_theme(theme_name: str) -> gpd_.GeoDataFrame:
        frames = [
            read_transform(release_dir / f"{dataset.name}{TRANSFORM_SUFFIX}")
            for dataset in get_theme_by_name(theme_name).datasets
        ]
        merged = gpd_.GeoDataFrame(pd.concat(frames, ignore_index=True), geometry="geometry", crs=frames[0].crs)
        # data-prep asserts NZGD2000 inputs; the water/coastline/island themes store EPSG:4167 already.
        return merged.to_crs(NZGD2000)

    coastline = read_theme("coastline")
    # Every offshore island group (including the Chatham Islands) is merged into the land before it is
    # inverted, so the sea surrounds them all, not just the mainland.
    island = read_theme("island")

    with tempfile.TemporaryDirectory() as tmp_name:
        tmp = Path(tmp_name)
        coastline_path = tmp / "coastline.parquet"
        island_path = tmp / "island.parquet"
        coastline_polygon_path = tmp / "coastline_polygon.parquet"

        coastline.to_parquet(coastline_path)
        island.to_parquet(island_path)

        # Existing data-prep scripts, unchanged: lines + island polygons -> merged land polygons.
        coastline_polygon.run(coastline_path, island_path, coastline_polygon_path)
        land = gpd_.read_parquet(coastline_polygon_path)

        bounds = land.geometry.bounds
        mid_longitude = (bounds["minx"] + bounds["maxx"]) / 2
        sea_frames = []
        for side, side_land in (("west", land[mid_longitude >= 0]), ("east", land[mid_longitude < 0])):
            if side_land.empty:
                continue
            side_land_path = tmp / f"land_{side}.parquet"
            side_sea_path = tmp / f"sea_{side}.parquet"
            side_land.to_parquet(side_land_path)
            sea_polygon.run(side_land_path, side_sea_path)
            sea_frames.append(gpd_.read_parquet(side_sea_path))

        sea = gpd_.GeoDataFrame(
            pd.concat(sea_frames, ignore_index=True), geometry="geometry", crs=sea_frames[0].crs
        ).reset_index(drop=True)

    target_crs = gdf.crs
    if target_crs is not None:
        sea = sea.to_crs(target_crs)
    count = len(sea)
    result = gpd_.GeoDataFrame(
        {
            "id": sea["id"].astype("string").to_numpy(),
            "created_at": sea["created_at"].to_numpy(),
            "updated_at": sea["updated_at"].to_numpy(),
            "t50_fid": [None] * count,
            "type": "moana",
            "subtype": [None] * count,
            "name": [None] * count,
            "group_name": [None] * count,
            "height": [None] * count,
            "elevation": [None] * count,
            "perennial": [None] * count,
            "temperature_indicator": [None] * count,
            "theme": "land_cover",
            "metadata": [None] * count,
        },
        geometry=sea.geometry.to_numpy(),
        crs=target_crs,
    )

    logger.info(
        "generate_sea_polygon",
        extra={"dataset": td.name, "release": release_id, "features": count},
    )
    return result


def split_bay_inlet_gorge_valley(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Split the NZGB combined geographic_name types by feature name.

    NZGB records one `desc_code` for each pair - BAY for bays and inlets, GORG for gorges and
    valleys - which the corrections translate to the combined `bay_inlet`/`gorge_valley`. Here each
    is resolved to the specific type: a name containing "inlet" becomes `inlet` (otherwise `bay`),
    and a name containing "valley" becomes `valley` (otherwise `gorge`).
    """
    import numpy as np

    if "type" not in gdf.columns:
        return gdf

    name = gdf["name"].astype("string").fillna("")
    type_col = gdf["type"].astype("string")

    bay_inlet = (type_col == "bay_inlet").fillna(False)
    gdf.loc[bay_inlet, "type"] = np.where(name[bay_inlet].str.contains("inlet", case=False), "inlet", "bay")

    gorge_valley = (type_col == "gorge_valley").fillna(False)
    gdf.loc[gorge_valley, "type"] = np.where(name[gorge_valley].str.contains("valley", case=False), "valley", "gorge")

    logger.info(
        "split_bay_inlet_gorge_valley",
        extra={
            "dataset": td.name,
            "release": release_id,
            "bay_inlet": int(bay_inlet.sum()),
            "gorge_valley": int(gorge_valley.sum()),
        },
    )
    return gdf


def fish_farm_species(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Merge a fish farm's species, read into `subtype` from the raw `type` column (see the
    `nz_fish_farm_polygons_topo_150k` mapping), into `species`, and null `subtype` - `type`
    isn't a structure_subtype, it's where some releases park the species instead of `species`.
    """
    gdf["species"] = gdf["species"].astype("string").fillna(gdf["subtype"].astype("string"))
    gdf["subtype"] = None
    return gdf


def gate_closed_status(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """A gate's `restrictns` value of "closed" describes the gate's current state, not a
    structure_subtype (`closed` isn't a valid one) - it belongs in `status` instead. Move it
    there and null the subtype, so only genuine subtype values (e.g. `locked`) remain.
    """
    closed = gdf["subtype"].astype("string").eq("closed").fillna(False)
    gdf.loc[closed, "status"] = "closed"
    gdf.loc[closed, "subtype"] = None

    logger.info(
        "gate_closed_status",
        extra={"dataset": td.name, "release": release_id, "closed": int(closed.sum())},
    )
    return gdf


def drop_building_invalid_subtypes(gdf: gpd.GeoDataFrame, td: ThemeDataset, release_id: int) -> gpd.GeoDataFrame:
    """Drop building records with invalid subtypes not in the schema.

    BM-1783: `chimney` (10 features, releases 32-36) and `railway station` (2 features, releases
    41-42) are not valid values in the building_subtype ENUM. These records are non-functional
    and should be dropped rather than assigned a placeholder value.
    """
    import pandas as pd

    invalid_subtypes = {"railway station", "chimney"}
    subtype_col = gdf["subtype"].astype("string")
    to_drop = subtype_col.isin(invalid_subtypes)

    if not to_drop.any():
        return gdf

    dropped_count = to_drop.sum()
    t50_fids = pd.to_numeric(gdf.loc[to_drop, "t50_fid"], errors="coerce").astype(int).tolist()

    logger.info(
        "dropping building records with invalid subtypes",
        extra={
            "dataset": td.name,
            "release": release_id,
            "dropped": dropped_count,
            "invalid_subtypes": list(invalid_subtypes),
            "t50_fids": sorted(t50_fids),
        },
    )
    return gdf[~to_drop].reset_index(drop=True)


FIXUPS: dict[str, Fixup] = {
    "build_carto_symbol_metadata": build_carto_symbol_metadata,
    "build_nzgb_metadata": build_nzgb_metadata,
    "build_road_metadata": build_road_metadata,
    "carto_text_example_point_id": carto_text_example_point_id,
    "carto_text_multiline_alignment": carto_text_multiline_alignment,
    "carto_text_split_zig_zag": carto_text_split_zig_zag,
    "carto_text_styling": carto_text_styling,
    "drop_building_invalid_subtypes": drop_building_invalid_subtypes,
    "drop_degenerate_fences": drop_degenerate_fences,
    "drop_degenerate_roads": drop_degenerate_roads,
    "drop_degenerate_tracks": drop_degenerate_tracks,
    "drop_empty_residential_areas": drop_empty_residential_areas,
    "drop_records_with_null_name": drop_records_with_null_name,
    "drop_railway_multiline_r38": drop_railway_multiline_r38,
    "drop_small_shingle_polygons": drop_small_shingle_polygons,
    "drop_small_scrub_polygons": drop_small_scrub_polygons,
    "fish_farm_species": fish_farm_species,
    "gate_closed_status": gate_closed_status,
    "generate_dms_grid_features": generate_dms_grid_features,
    "generate_nztm_grid_features": generate_nztm_grid_features,
    "generate_sea_polygon": generate_sea_polygon,
    "polygonize_boundaries": polygonize_boundaries,
    "promote_to_multi": promote_to_multi,
    "split_and_drop_scrub_artifacts": split_and_drop_scrub_artifacts,
    "split_bay_inlet_gorge_valley": split_bay_inlet_gorge_valley,
    "split_multipart_features": split_multipart_features,
    "text_encoding": text_encoding,
    "contour_number": contour_number,
    "contour_type": contour_type,
    "orientation_degrees": orientation_degrees,
    "map_sheet_drop_index_sheets": map_sheet_drop_index_sheets,
    "map_sheet_origin": map_sheet_origin,
    "map_sheet_example_name_fixes": map_sheet_example_name_fixes,
    "map_sheet_example_point_id": map_sheet_example_point_id,
    "map_sheet_published": map_sheet_published,
    "map_sheet_t50_fid": map_sheet_t50_fid,
}
