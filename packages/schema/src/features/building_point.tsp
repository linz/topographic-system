import "@typespec/json-schema";
import "../common.tsp";
import "./building.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("building_point")
@extension("additionalProperties", false)
model building_point {
  ...TopographicFeature;
  type: "building";
  subtype: building_subtype | null;
  status: building_status | null;
  name: string | null;
  orientation: int32 | null;
  theme: Theme.Buildings;
  metadata: string | null;
  ...GeoParquet;
}
