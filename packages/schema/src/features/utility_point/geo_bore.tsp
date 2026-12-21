import "@typespec/json-schema";
import "../../common.tsp";
import "../utility_point.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model UtilityPointGeoBore {
  ...TopographicFeature;
  type: "geo_bore";
  orientation: int32 | null;
  theme: Theme.Utility;
  metadata: string | null;
  ...GeoParquet;
}
