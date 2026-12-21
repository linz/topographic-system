import "@typespec/json-schema";
import "../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("descriptive_text")
@extension("additionalProperties", false)
model descriptive_text {
  ...TopographicFeature;
  type: "descriptive_text";
  info_display: string | null;
  size: float64 | null;
  theme: Theme.Annotation;
  metadata: string | null;
  ...GeoParquet;
}
