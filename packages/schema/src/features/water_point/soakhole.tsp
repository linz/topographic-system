import "@typespec/json-schema";
import "../../common.tsp";
import "../water.tsp";
import "../water_point.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model WaterPointSoakhole {
  ...TopographicFeature;
  type: "soakhole";
  name: string | null;
  height: float64 | null;
  orientation: int32 | null;
  temperature_indicator: water_temperature_indicator | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
