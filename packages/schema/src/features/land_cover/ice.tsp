import "@typespec/json-schema";
import "../../common.tsp";
import "../land_cover.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model LandCoverIce {
  ...TopographicFeature;
  type: "ice";
  name: string | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
