import "@typespec/json-schema";
import "../../common.tsp";
import "../relief_point.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model ReliefPointWaterfall {
  ...TopographicFeature;
  type: "waterfall";
  name: string | null;
  elevation: int32 | null;
  height: float64 | null;
  orientation: int32 | null;
  theme: Theme.Relief;
  metadata: string | null;
  ...GeoParquet;
}
