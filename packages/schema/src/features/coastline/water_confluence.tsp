import "@typespec/json-schema";
import "../../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model CoastlineWaterConfluence {
  ...TopographicFeature;
  type: "water_confluence";
  elevation: int32 | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
