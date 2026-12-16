import "@typespec/json-schema";
import "../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("relief")
@extension("additionalProperties", false)
model relief {
  ...TopographicFeature;
  type: "waterfall" | "rapid";
  name: string | null;
  height: float64 | null;
  theme: Theme.Relief;
  ...TopographicMetadata;
  ...GeoParquet;
}
