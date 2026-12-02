# FID matching tool

[`fid_matching_tool.py`](fid_matching_tool.py) aligns feature identifiers
between LDS export layers and their corresponding LAMPS source layers.

## What it does

For each configured `LayerPair`, the tool:

1. Reads both GeoPackage layers and requires a `t50_fid` field. If the source
   layer does not already have one, its GeoPackage `fid` is used.
2. Normalises the CRS and matches features on `t50_fid`.
3. Writes identifier matches to
   `<lamps_layer>_matched_fid.parquet`.
4. Spatially compares remaining features and writes proposed matches to
   `<lamps_layer>_matched_spatial.parquet`.

The spatial matching rules are:

- lines use the midpoint, buffered by one coordinate unit, and `intersects`;
- polygons use a representative point and `within`;
- other geometry types use a one-unit buffer and `intersects`;
- each LAMPS feature can be used at most once.

Duplicate `t50_fid` values in LDS are rejected. Duplicate values in LAMPS are
renumbered in memory so they do not create ambiguous joins; the source
GeoPackage is not changed by the matching step.

## Configuration

The script is configured in the source file rather than through command-line
paths. Before running it, update:

- `LAYER_PAIRS`: the LDS and LAMPS GeoPackage paths and layer names;
- `OUTPUT_DIRECTORY`: the directory for Parquet output.

If the datasets have different CRS definitions, LAMPS geometry is corrected
or reprojected to the LDS CRS before matching.

## Recommended workflow

Run matching first:

```powershell
python product\fid_matching_tool.py
```

Review the `*_matched_spatial.parquet` files in a GIS application or with
Pandas/GeoPandas. The `auto_pk` column identifies the LAMPS source feature
that will be updated, and `lds_t50_fid` is the replacement value.

Validate proposed source updates without changing the GeoPackage:

```powershell
python product\fid_matching_tool.py --skip-matching --update-source-fids --dry-run-source-update
```

After review, apply the updates:

```powershell
python product\fid_matching_tool.py --skip-matching --update-source-fids
```

The update step validates that every source key still exists, rejects null or
duplicate update keys, and updates all configured layers in a transaction per
LAMPS database. Keep a backup of the source GeoPackage and retain the spatial
match Parquet files as review evidence.

## Command-line options

| Option | Purpose |
| --- | --- |
| *(none)* | Regenerate both match outputs. |
| `--skip-matching` | Reuse existing spatial-match Parquet files. Requires `--update-source-fids`. |
| `--update-source-fids` | Update `t50_fid` in the LAMPS GeoPackages. |
| `--dry-run-source-update` | Validate and report updates without writing them. Requires `--update-source-fids`. |
