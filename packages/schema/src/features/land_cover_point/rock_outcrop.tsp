import "@typespec/json-schema";
import "../../common.tsp";
import "../land_cover_point.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model LandCoverPointRockOutcrop {
  ...TopographicFeature;
  type: "rock_outcrop";
  orientation: int32;
  elevation: int32;
  subtype: rock_outcrop_subtype;
  name: string | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
