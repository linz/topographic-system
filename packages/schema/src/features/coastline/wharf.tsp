import "@typespec/json-schema";
import "../../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model CoastlineWharf {
  ...TopographicFeature;
  type: "wharf";
  elevation: int32 | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
