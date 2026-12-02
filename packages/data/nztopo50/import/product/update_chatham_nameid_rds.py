"""Prepare Chatham Islands road features for name/ID updates."""

import geopandas as gpd


new_road_name_db = r"C:\Data\Topo50\LAMPS-downloads\LAMPS-downloads-islands-extra_10-11-2026\chatham-islands-extra\island-roadids-update\road_name_match_qa.gpkg"

road_name_layer = "road_name_match_qa"

source_shp_file = r"C:\Data\Topo50\LAMPS-downloads\LAMPS-downloads-islands-extra_10-11-2026\chatham-islands-extra\original-roads\linz_road_cl.shp"

target_shp_file = r"C:\Data\Topo50\LAMPS-downloads\LAMPS-downloads-islands-extra_10-11-2026\chatham-islands-extra\linz_road_cl.shp"



def read_and_join_roads() -> gpd.GeoDataFrame:
	"""Read roads and update matched ``name`` and ``name_id`` values."""
	road_name_table = gpd.read_file(
		new_road_name_db,
		layer=road_name_layer,
		engine="pyogrio",
	)
	source_roads = gpd.read_file(source_shp_file, engine="pyogrio")

	for dataframe, source_name in (
		(road_name_table, "road-name table"),
		(source_roads, "source Shapefile"),
	):
		if "t50_fid" not in dataframe.columns:
			raise ValueError(f"{source_name} does not contain a t50_fid column")

	missing_lookup_fields = [
		field for field in ("name", "road_id") if field not in road_name_table.columns
	]
	if missing_lookup_fields:
		raise ValueError(
			"Road-name table is missing update field(s): "
			f"{', '.join(missing_lookup_fields)}"
		)
	missing_source_fields = [
		field for field in ("name", "name_id") if field not in source_roads.columns
	]
	if missing_source_fields:
		raise ValueError(
			"Source Shapefile is missing update field(s): "
			f"{', '.join(missing_source_fields)}"
		)

	road_name_attributes = (
		road_name_table.drop_duplicates(subset="t50_fid", keep="first")
		[["t50_fid", "name", "road_id"]]
		.rename(
			columns={
				"name": "_lookup_name",
				"road_id": "_lookup_road_id",
			}
		)
	)
	road_name_attributes["_lookup_road_id"] = (
		road_name_attributes["_lookup_road_id"].astype("Int64").astype("string")
	)

	joined = source_roads.merge(
		road_name_attributes,
		on="t50_fid",
		how="left",
		indicator="_road_name_match",
	)
	matched = joined["_road_name_match"].eq("both")
	joined.loc[matched, "name"] = joined.loc[matched, "_lookup_name"]
	joined.loc[matched, "name_id"] = joined.loc[matched, "_lookup_road_id"]

	return joined.drop(
		columns=["_lookup_name", "_lookup_road_id", "_road_name_match"]
	)


if __name__ == "__main__":
	joined_roads = read_and_join_roads()
	joined_roads.to_file(
		target_shp_file,
		driver="ESRI Shapefile",
		engine="pyogrio",
		index=False,
	)
	print(f"Updated and saved {len(joined_roads)} road features to {target_shp_file}")
