"""Export GPKG multipart line or polygon features with more than one part."""

from __future__ import annotations

import argparse
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyogrio

DEFAULT_GPKG_PATH = Path(r"C:\Data\toposource\topographic-data\topographic-data.gpkg")
DEFAULT_LAYERS = ("vegetation", "land_cover", "railway_line")
USE_DEFAULTS = False
EXPORT_GEOJSON_FILES = False
DEFAULT_OUTPUT_CSV_FILE = Path(r"C:\Temp\export\multipart_count_features.csv")
DEFAULT_FEATURE_OUTPUT_DIRECTORY = Path(r"C:\Temp\export\multipart_feature_geojson")
OUTPUT_FIELDS = ["id", "t50_fid", "type", "subtype", "created_at"]
TARGET_CRS = "EPSG:2193"
SMALL_GEOMETRY_THRESHOLD = 1.0
SUPPORTED_GEOMETRY_TYPES = {
    "LineString",
    "MultiLineString",
    "Polygon",
    "MultiPolygon",
}


def line_or_polygon_layers(gpkg_path: Path) -> tuple[str, ...]:
    """Return all line and polygon layer names in a GeoPackage."""
    layers = tuple(
        str(layer_name)
        for layer_name, geometry_type in pyogrio.list_layers(gpkg_path)
        if geometry_type
        and str(geometry_type).lower().replace(" ", "").endswith(
            ("linestring", "polygon")
        )
    )
    if not layers:
        raise ValueError(f"No line or polygon layers found in {gpkg_path}")
    return layers


def projected_features(gpkg_path: Path, layer_name: str) -> gpd.GeoDataFrame:
    """Read a layer and transform it to NZTM2000 for metre-based checks."""
    features = pyogrio.read_dataframe(gpkg_path, layer=layer_name, read_geometry=True)
    if features.crs is None:
        raise ValueError(f"Layer {layer_name!r} has no CRS")
    return features.to_crs(TARGET_CRS)


def geometry_part_count(geometry: object) -> int:
    """Return the number of line or polygon parts in a supported geometry."""
    if geometry is None or getattr(geometry, "geom_type", None) not in SUPPORTED_GEOMETRY_TYPES:
        return 0
    if geometry.geom_type in {"MultiLineString", "MultiPolygon"}:
        return len(geometry.geoms)
    return 1


def geometry_size_check(geometry: object) -> tuple[str, float] | None:
    """Return the size check and measurement for a supported geometry."""
    geometry_type = getattr(geometry, "geom_type", None)
    if geometry_type in {"LineString", "MultiLineString"}:
        length = geometry.length
        return ("line_length_lt_1m", length) if length < SMALL_GEOMETRY_THRESHOLD else None
    if geometry_type in {"Polygon", "MultiPolygon"}:
        area = geometry.area
        return ("polygon_area_lt_1m2", area) if area < SMALL_GEOMETRY_THRESHOLD else None
    return None


def feature_checks(features: gpd.GeoDataFrame) -> pd.DataFrame:
    """Return check labels and measurements for each feature."""
    checks = []
    measurements = []
    for geometry in features.geometry:
        size_check = geometry_size_check(geometry)
        labels = []
        if geometry_part_count(geometry) > 1:
            labels.append("multipart")
        measurement = pd.NA
        if size_check is not None:
            labels.append(size_check[0])
            measurement = size_check[1]
        checks.append(";".join(labels))
        measurements.append(measurement)
    return pd.DataFrame(
        {"geometry_check": checks, "measurement_m": measurements},
        index=features.index,
    )


def find_multipart_features(gpkg_path: Path, layer_name: str) -> pd.DataFrame:
    """Return features with multipart or sub-metre geometries."""
    features = projected_features(gpkg_path, layer_name)
    for field_name in OUTPUT_FIELDS:
        if field_name not in features:
            features[field_name] = pd.NA
    checks = feature_checks(features)
    flagged_features = features.loc[checks["geometry_check"] != "", OUTPUT_FIELDS].copy()
    flagged_features["t50_fid"] = pd.to_numeric(
        flagged_features["t50_fid"], errors="raise"
    ).astype("Int64")
    flagged_features.insert(0, "layer", layer_name)
    flagged_features["geometry_check"] = checks.loc[
        flagged_features.index, "geometry_check"
    ]
    flagged_features["measurement_m"] = checks.loc[
        flagged_features.index, "measurement_m"
    ]
    flagged_features["part_count"] = features.geometry.map(geometry_part_count).loc[
        flagged_features.index
    ]
    return flagged_features


def write_multipart_feature_geojsons(
    gpkg_path: Path, layer_name: str, output_directory: Path
) -> int:
    """Write each flagged feature to its own GeoJSON file."""
    features = projected_features(gpkg_path, layer_name)
    checks = feature_checks(features)
    flagged_features = features.loc[checks["geometry_check"] != ""]
    output_directory.mkdir(parents=True, exist_ok=True)
    written_feature_count = 0

    for _, feature in flagged_features.iterrows():
        feature_id = str(feature["id"])
        try:
            t50_fid = int(feature["t50_fid"])
        except (TypeError, ValueError, OverflowError):
            print(
                f"Skipping layer={layer_name} feature_id={feature_id}: "
                "missing or invalid t50_fid"
            )
            continue
        output_path = output_directory / f"{layer_name}_{t50_fid}_{feature_id}.geojson"
        gpd.GeoDataFrame([feature], crs=features.crs).to_file(
            output_path, driver="GeoJSON"
        )
        written_feature_count += 1

    return written_feature_count


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Export multipart line or polygon features and geometries smaller "
            "than one metre or square metre."
        )
    )
    parser.add_argument("--gpkg", type=Path, default=DEFAULT_GPKG_PATH)
    parser.add_argument(
        "--layers",
        nargs="+",
        default=None,
        help=(
            "Layers to check. When omitted, use DEFAULT_LAYERS if USE_DEFAULTS "
            "is true; otherwise discover all line and polygon layers."
        ),
    )
    parser.add_argument(
        "--output-csv-file", type=Path, default=DEFAULT_OUTPUT_CSV_FILE
    )
    parser.add_argument(
        "--feature-output-directory",
        type=Path,
        default=DEFAULT_FEATURE_OUTPUT_DIRECTORY,
    )
    parser.add_argument(
        "--export-geojson-files",
        action="store_true",
        default=EXPORT_GEOJSON_FILES,
        help="Export each flagged feature to an individual GeoJSON file.",
    )
    return parser.parse_args()


def main() -> None:
    arguments = parse_arguments()
    layers = (
        tuple(arguments.layers)
        if arguments.layers is not None
        else DEFAULT_LAYERS
        if USE_DEFAULTS
        else line_or_polygon_layers(arguments.gpkg)
    )
    if arguments.output_csv_file.parent.is_file():
        raise ValueError(
            "The parent directory for --output-csv-file is an existing file: "
            f"{arguments.output_csv_file.parent}"
        )
    multipart_features = pd.concat(
        [
            find_multipart_features(arguments.gpkg, layer_name)
            for layer_name in layers
        ],
        ignore_index=True,
    )
    arguments.output_csv_file.parent.mkdir(parents=True, exist_ok=True)
    multipart_features.to_csv(arguments.output_csv_file, index=False)
    if arguments.export_geojson_files:
        written_feature_count = sum(
            write_multipart_feature_geojsons(
                arguments.gpkg, layer_name, arguments.feature_output_directory
            )
            for layer_name in layers
        )
    else:
        written_feature_count = 0
    print(
        f"Wrote {len(multipart_features)} flagged feature(s) to "
        f"{arguments.output_csv_file}"
    )
    if arguments.export_geojson_files:
        print(
            f"Wrote {written_feature_count} GeoJSON feature file(s) to "
            f"{arguments.feature_output_directory}"
        )
    else:
        print("Skipped GeoJSON feature export")


if __name__ == "__main__":
    main()
