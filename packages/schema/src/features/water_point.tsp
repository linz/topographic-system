import "@typespec/json-schema";
import "../common.tsp";
import "./water.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("water_point")
@extension("additionalProperties", false)
model water_point {
  ...TopographicFeature;
  type: water_point_type;
  name: string | null;
  height: float64 | null;
  orientation: int32 | null;
  temperature_indicator: water_temperature_indicator | null;
  theme: Theme.Landcover;
  ...TopographicMetadata;
  ...GeoParquet;
}

enum water_point_type {
  Soakhole: "soakhole",
  Spring: "spring",
}
