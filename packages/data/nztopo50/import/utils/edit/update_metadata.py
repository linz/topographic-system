"""Convert feature metadata JSON arrays to objects keyed by table column."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import geopandas as gpd
import pandas as pd
import pyogrio

DEFAULT_GPKG_PATH = Path(r"C:\Data\toposource\topographic-data\topographic-data.gpkg")


def convert_metadata(value: str) -> str:
    """Convert metadata entries to an object keyed by their table_column values."""
    try:
        metadata = json.loads(value)
    except json.JSONDecodeError as error:
        raise ValueError(f"Invalid metadata JSON at character {error.pos}: {error.msg}") from error

    converted_metadata: dict[str, Any]
    if isinstance(metadata, dict) and "table_column" not in metadata:
        for table_column, details in metadata.items():
            if not isinstance(table_column, str) or not table_column:
                raise ValueError("Converted metadata keys must be non-empty strings")
            if not isinstance(details, dict):
                raise ValueError(f"Converted metadata entry {table_column!r} must be an object")
        converted_metadata = metadata
    else:
        entries = [metadata] if isinstance(metadata, dict) else metadata
        if not isinstance(entries, list):
            raise ValueError("Metadata must be a JSON array or object")

        converted_metadata = {}
        for index, entry in enumerate(entries):
            if not isinstance(entry, dict):
                raise ValueError(f"Metadata entry {index} must be an object")
            table_column = entry.get("table_column") or entry.get("source_column")
            if not isinstance(table_column, str) or not table_column:
                raise ValueError(f"Metadata entry {index} requires a non-empty table_column or source_column")
            if table_column in converted_metadata:
                raise ValueError(f"Metadata contains duplicate table_column {table_column!r}")
            converted_metadata[table_column] = {
                key: item_value for key, item_value in entry.items() if key != "table_column"
            }

    return json.dumps(converted_metadata, ensure_ascii=True, separators=(",", ":"))


def update_metadata(gpkg_path: Path, layer_name: str, *, dry_run: bool = False) -> int:
    """Validate metadata and rewrite the layer through GeoPandas when needed."""
    if not gpkg_path.is_file():
        raise FileNotFoundError(f"GeoPackage not found: {gpkg_path}")

    try:
        layer_info = pyogrio.read_info(gpkg_path, layer=layer_name)
    except pyogrio.errors.DataLayerError as error:
        raise ValueError(f"Layer {layer_name!r} does not exist in {gpkg_path}") from error

    primary_key = layer_info["fid_column"]
    if not isinstance(primary_key, str) or not primary_key:
        raise ValueError(f"Layer {layer_name!r} has no named feature ID column")

    column_names = {str(field) for field in layer_info["fields"]}
    if "metadata" not in column_names:
        raise ValueError(f"Layer {layer_name!r} has no metadata field")

    features = gpd.read_file(
        gpkg_path,
        layer=layer_name,
        engine="pyogrio",
        fid_as_index=True,
    )
    update_count = 0
    for feature_id, value in features["metadata"].items():
        if pd.isna(value):
            continue
        if not isinstance(value, str):
            raise ValueError(f"Metadata for {primary_key}={feature_id!r} is not text")
        try:
            converted = convert_metadata(value)
            for table_column in json.loads(converted):
                if table_column not in column_names:
                    raise ValueError(f"Metadata references missing field {table_column!r}")
        except ValueError as error:
            raise ValueError(
                f"Invalid metadata in layer {layer_name!r} at {primary_key}={feature_id!r}: {error}"
            ) from error
        if converted != value:
            features.at[feature_id, "metadata"] = converted
            update_count += 1

    if not dry_run and update_count:
        output = features.reset_index(names=primary_key)
        output.to_file(
            gpkg_path,
            layer=layer_name,
            driver="GPKG",
            engine="pyogrio",
            index=False,
            layer_options={"FID": primary_key},
        )

    action = "Would update" if dry_run else "Updated"
    print(f"{action} {update_count} metadata value(s) in {layer_name!r} ({gpkg_path})")
    return update_count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=("Convert GeoPackage metadata JSON to objects keyed by table_column."))
    parser.add_argument("layer_name", help="GeoPackage layer to update.")
    parser.add_argument(
        "--gpkg-path",
        type=Path,
        default=DEFAULT_GPKG_PATH,
        help="GeoPackage file to update (default: %(default)s).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and report changes without updating the GeoPackage.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    update_metadata(args.gpkg_path, args.layer_name, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
