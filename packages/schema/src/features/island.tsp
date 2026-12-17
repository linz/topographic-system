import "@typespec/json-schema";
import "../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("island")
@extension("additionalProperties", false)
model island {
  ...TopographicFeature;
  type: "island";
  name: string | null;
  group_name: string | null;
  sub_group_name: string | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
