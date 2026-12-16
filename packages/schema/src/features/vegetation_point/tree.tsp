import "@typespec/json-schema";
import "../../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model VegetationPointTree {
  ...TopographicFeature;
  type: "tree";
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
