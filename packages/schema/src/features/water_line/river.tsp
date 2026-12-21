import "@typespec/json-schema";
import "../../common.tsp";
import "../water.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model WaterLineRiver {
  ...TopographicFeature;
  type: "river";
  name: string | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
