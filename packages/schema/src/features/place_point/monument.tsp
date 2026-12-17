import "@typespec/json-schema";
import "../../common.tsp";
import "../place_point.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model PlacePointMonument {
  ...TopographicFeature;
  type: "monument";
  subtype: composition_subtype | null;
  name: string | null;
  theme: Theme.Landuse;
  metadata: string | null;
  ...GeoParquet;
}
