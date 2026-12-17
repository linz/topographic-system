import "@typespec/json-schema";
import "../../common.tsp";
import "../land_cover_point.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model LandCoverPointSwamp {
  ...TopographicFeature;
  type: "swamp";
  orientation: null;
  elevation: null;
  subtype: null;
  name: string | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
