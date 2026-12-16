import "@typespec/json-schema";
import "../../common.tsp";
import "../land_cover.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model LandCoverShingle {
  ...TopographicFeature;
  type: "shingle";
  name: string | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
