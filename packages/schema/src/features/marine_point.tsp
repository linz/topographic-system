import "@typespec/json-schema";
import "../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("marine_point")
@extension("additionalProperties", false)
model marine_point {
  ...TopographicFeature;
  type: "rock";
  subtype: composition_subtype | null;
  name: string | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
