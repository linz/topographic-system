import "@typespec/json-schema";
import "../../common.tsp";
import "../land_use.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model LandUseLineDogRacetrack {
  ...TopographicFeature;
  type: "dog_racetrack";
  subtype: land_use_subtype | null;
  name: string | null;
  theme: Theme.Landuse;
  metadata: string | null;
  ...GeoParquet;
}
