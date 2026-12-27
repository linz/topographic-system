"""End-to-end tests: run each fixture scenario through the validator factory.

Discovers every scenario under fixtures/{examples,counterexamples}/,
writes temporary parquet and gpkg from the geojson files, and
asserts that
 - examples pass validation
 - counterexamples fail validation
"""

import json
import subprocess
from importlib.resources import as_file
from pathlib import Path

import geopandas as gpd
import pytest

FIXTURES_DIR = Path(__file__).parent / "fixtures"
CONFIG_PATH = Path(__file__).parent.parent / "config" / "default_config.json"


def _write_fixtures(geojson_files: list[Path], dest: Path) -> dict[str, str]:
    """Returns {"gpkg": path, "parquet": path}."""
    dest.mkdir(parents=True, exist_ok=True)
    gpkg_path = dest / "data.gpkg"
    for file in geojson_files:
        gdf = gpd.GeoDataFrame.from_file(file)
        gdf.to_file(gpkg_path, driver="GPKG", layer=file.stem)
        gdf.to_parquet(dest / f"{file.stem}.parquet")
    return {
        "gpkg": str(gpkg_path),
        "parquet": str(dest / "files.parquet"),  # files.parquet is expected by validation CLI
    }


def _build_config(full_config: dict, rule_name: str, table: str, scenario: str) -> dict:
    """Extract just the relevant rule entry into a minimal config."""
    matching = [
        entry for entry in full_config[rule_name] if entry.get("layername") == scenario and entry.get("table") == table
    ]
    if not matching:
        raise LookupError(f"No config entry for {rule_name}/{table}/{scenario}")
    return {rule_name: matching}


def _discover_examples() -> list:
    params = []
    with as_file(FIXTURES_DIR) as fixtures_path:
        for scenario_dir in [
            *fixtures_path.glob("examples/*/*/*/*/"),
            *fixtures_path.glob("counterexamples/*/*/*/*/"),
        ]:
            scenario_id = scenario_dir.parts[-5:]
            geojsons = sorted(scenario_dir.glob("*.geojson"))
            if geojsons:
                params.append(
                    pytest.param(
                        scenario_dir,
                        id="-".join(scenario_id),
                    )
                )
            else:
                raise ValueError(f"No .geojson files found in {scenario_dir}")
    return params


@pytest.fixture(scope="session")
def full_config() -> dict:
    """Load the validation config once per session."""
    if CONFIG_PATH.is_file():
        with CONFIG_PATH.open() as fh:
            data = json.load(fh)
        assert isinstance(data, dict)
        return data
    raise FileNotFoundError(f"Config file not found: {CONFIG_PATH}")


@pytest.mark.parametrize("scenario_dir", _discover_examples())
def test_validation_e2e(scenario_dir, full_config, tmp_path, subtests):
    role, table, rule_name, scenario, test_case = scenario_dir.parts[-5:]
    minimal_config = _build_config(full_config, rule_name, table, scenario)
    config_file = tmp_path / "minimal_config.json"
    config_file.write_text(json.dumps(minimal_config, indent=2))

    geojson_files = sorted(scenario_dir.glob("*.geojson"))
    db_paths = _write_fixtures(geojson_files, tmp_path / "data")

    for file_format, db_path in db_paths.items():
        message = f"{scenario}:{role[0].upper()}:{test_case} ({file_format}): {role}/{table}/{rule_name}/{scenario}"
        with subtests.test(msg=message):
            out_dir = tmp_path / f"out_{file_format}"

            result = subprocess.run(
                [
                    "uv",
                    "run",
                    "topographic_validation",
                    "--db-path",
                    db_path,
                    "--config-file",
                    str(config_file),
                    "--output-dir",
                    str(out_dir),
                    "--report-only",
                ],
                capture_output=True,
                text=True,
                timeout=60,
            )

            assert result.returncode == 0, f"CLI failed (exit {result.returncode}):\n{result.stderr}"

            summary_file = out_dir / "validation_summary_report.json"
            assert summary_file.exists(), f"No summary report in {out_dir}"
            summary = json.loads(summary_file.read_text())

            if role == "examples":
                assert summary.get(rule_name) is False, (
                    f"expected no errors for {message}, but summary[{rule_name}] = {summary.get(rule_name)}"
                )
            else:
                assert summary.get(rule_name) is True, (
                    f"expected errors for {message}, but summary[{rule_name}] = {summary.get(rule_name)}"
                )


@pytest.mark.parametrize("options", [[], ["--no-export-gpkg", "--export-parquet"], ["--report-only"]])
def test_summary_links_only_written_geopackages(full_config, tmp_path, options):
    rule = "feature_not_contains_layers"
    scenario = "runway-not-in-airport-polygons"
    fixture = FIXTURES_DIR / "counterexamples" / "airport" / rule / scenario / "default"
    db = _write_fixtures(sorted(fixture.glob("*.geojson")), tmp_path / "data")
    config = tmp_path / "config.json"
    config.write_text(json.dumps(_build_config(full_config, rule, "airport", scenario)))
    out_dir = tmp_path / "out"
    subprocess.run(
        [
            "uv",
            "run",
            "topographic_validation",
            "--db-path",
            db["gpkg"],
            "--config-file",
            str(config),
            "--output-dir",
            str(out_dir),
            *options,
        ],
        check=True,
        timeout=60,
    )
    summary = json.loads((out_dir / "validation_summary_report.json").read_text())
    assert summary[rule] is True
    if options:
        assert not any(key.endswith(("_output_file", "_output_layers")) for key in summary)
    else:
        assert summary["feature_not_contains_output_file"] == "topology_not_intersect.gpkg"
        path = out_dir / summary["feature_not_contains_output_file"]
        assert summary["feature_not_contains_output_layers"] == [f"{scenario}_not_intersect_runway"]
        for layer in summary["feature_not_contains_output_layers"]:
            assert not gpd.read_file(path, layer=layer).empty
        assert "feature_not_on_output_file" not in summary


def test_summary_tracks_multiple_self_intersection_layers(tmp_path):
    from shapely.geometry import LineString, Point
    from topographic_validation.validators.gpkg import GpkgTopologyValidator

    validator = GpkgTopologyValidator(
        summary_report={},
        export_validation_data=True,
        db_url="input.gpkg",
        table="roads",
        export_layername="roads",
        output_dir=str(tmp_path),
    )
    validator.gdf = gpd.GeoDataFrame(geometry=[], crs="EPSG:2193")
    validator.set_exports(export_parquet=False)
    points = [{"geometry": Point(1, 2)}]
    lines = [{"geometry": LineString([(1, 2), (3, 4)])}]
    validator.save_intersection_outputs([], points, lines, [])
    summary = validator.summary_report
    assert summary["self_intersect_output_file"] == "topology_self_intersect.gpkg"
    assert summary["self_intersect_output_layers"] == ["roads_errors_points", "roads_errors_lines"]
    for layer in summary["self_intersect_output_layers"]:
        assert not gpd.read_file(tmp_path / "topology_self_intersect.gpkg", layer=layer).empty
