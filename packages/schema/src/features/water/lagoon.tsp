import "@typespec/json-schema";
import "../../common.tsp";
import "../water.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model WaterLagoon {
  ...TopographicFeature;
  type: "lagoon";
  subtype: water_subtype | null;
  name: string | null;
  group_name: string | null;
  sub_group_name: string | null;
  height: float64 | null;
  elevation: int32 | null;
  perennial: water_perennial | null;
  temperature_indicator: water_temperature_indicator | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
