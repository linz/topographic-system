import "@typespec/json-schema";
import "../../common.tsp";
import "../water.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model WaterLineCanal {
  ...TopographicFeature;
  type: "canal";
  name: string | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
