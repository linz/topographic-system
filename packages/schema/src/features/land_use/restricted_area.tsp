import "@typespec/json-schema";
import "../../common.tsp";
import "../land_use.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model LandUseRestrictedArea {
  ...TopographicFeature;
  type: "restricted_area";
  subtype: land_use_subtype | null;
  status: land_use_status | null;
  name: string | null;
  substance_extracted: substance_extracted | null;
  theme: Theme.Landuse;
  metadata: string | null;
  ...GeoParquet;
}
