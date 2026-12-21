import "@typespec/json-schema";
import "../../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model VegetationPointScatteredScrub {
  ...TopographicFeature;
  type: "scattered_scrub";
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
