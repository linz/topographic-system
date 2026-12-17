import "@typespec/json-schema";
import "../../common.tsp";
import "../land_cover.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model LandCoverMoraine {
  ...TopographicFeature;
  type: "moraine";
  name: string | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
