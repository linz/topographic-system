import "@typespec/json-schema";
import "../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("nztopo50_carto_symbol")
@extension("additionalProperties", false)
model nztopo50_carto_symbol {
  ...TopographicFeature;
  type: carto_symbol_type;
  label: string | null;

  /** Label rotation in degrees clockwise from east. Null for symbols drawn unrotated. */
  orientation: int32 | null;

  metadata: string | null;
  ...GeoParquet;
}

enum carto_symbol_type {
  ContourNumber: "contour_number",
  GolfCourse: "golf_course",
  HighwayShield: "highway_shield",
  MineOpencast: "mine_opencast",
  MineTraining: "mine_training",
  MineUnderground: "mine_underground",
}
