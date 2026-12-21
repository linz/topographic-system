import "@typespec/json-schema";
import "../../common.tsp";
import "../land_cover_point.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model LandCoverPointFumarole {
  ...TopographicFeature;
  type: "fumarole";
  orientation: null;
  elevation: null;
  subtype: null;
  name: string | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
