import "@typespec/json-schema";
import "../../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model TrigPointGeodeticMark {
  ...TopographicFeature;
  type: "geodetic_mark";
  name: string | null;
  code: string | null;
  elevation: int32 | null;
  theme: Theme.Relief;
  metadata: string | null;
  ...GeoParquet;
}
