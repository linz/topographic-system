import "@typespec/json-schema";
import "../../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model ReliefRapid {
  ...TopographicFeature;
  type: "rapid";
  name: string | null;
  height: float64 | null;
  theme: Theme.Relief;
  metadata: string | null;
  ...GeoParquet;
}
