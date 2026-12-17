import "@typespec/json-schema";
import "../../common.tsp";
import "../vegetation.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model VegetationNative {
  ...TopographicFeature;
  type: "native";
  subtype: vegetation_subtype | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
