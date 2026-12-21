import "@typespec/json-schema";
import "../../common.tsp";
import "../land_cover.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model LandCoverMoraineWall {
  ...TopographicFeature;
  type: "moraine_wall";
  name: string | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
