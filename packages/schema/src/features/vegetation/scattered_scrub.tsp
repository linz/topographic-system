import "@typespec/json-schema";
import "../../common.tsp";
import "../vegetation.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model VegetationScatteredScrub {
  ...TopographicFeature;
  type: "scattered_scrub";
  subtype: vegetation_subtype | null;
  theme: Theme.Landcover;
  metadata: string | null;
  ...GeoParquet;
}
