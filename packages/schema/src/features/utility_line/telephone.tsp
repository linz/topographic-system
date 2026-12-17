import "@typespec/json-schema";
import "../../common.tsp";
import "../utility_line.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model UtilityLineTelephone {
  ...TopographicFeature;
  type: "telephone";
  subtype: utility_subtype | null;
  support_type: utility_supporttype | null;
  status: string | null;
  visibility: utility_visibility | null;
  theme: Theme.Utility;
  metadata: string | null;
  ...GeoParquet;
}
