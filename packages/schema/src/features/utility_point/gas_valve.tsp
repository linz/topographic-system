import "@typespec/json-schema";
import "../../common.tsp";
import "../utility_point.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model UtilityPointGasValve {
  ...TopographicFeature;
  type: "gas_valve";
  orientation: int32 | null;
  theme: Theme.Utility;
  metadata: string | null;
  ...GeoParquet;
}
