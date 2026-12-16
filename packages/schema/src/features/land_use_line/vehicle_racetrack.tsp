import "@typespec/json-schema";
import "../../common.tsp";
import "../land_use.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model LandUseLineVehicleRacetrack {
  ...TopographicFeature;
  type: "vehicle_racetrack";
  subtype: land_use_subtype | null;
  name: string | null;
  theme: Theme.Landuse;
  metadata: string | null;
  ...GeoParquet;
}
