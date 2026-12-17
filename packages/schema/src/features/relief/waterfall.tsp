import "@typespec/json-schema";
import "../../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model ReliefWaterfall {
  ...TopographicFeature;
  type: "waterfall";
  name: string | null;
  height: float64 | null;
  theme: Theme.Relief;
  metadata: string | null;
  ...GeoParquet;
}
