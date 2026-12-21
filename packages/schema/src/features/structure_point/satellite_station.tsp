import "@typespec/json-schema";
import "../../common.tsp";
import "../structure.tsp";
import "../structure_point.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model StructurePointSatelliteStation {
  ...TopographicFeature;
  type: "satellite_station";
  subtype: structure_subtype | null;
  tank_type: structure_tank_type | null;
  status: structure_status | null;
  name: string | null;
  height: float64 | null;
  orientation: int32 | null;
  theme: Theme.Structures;
  metadata: string | null;
  ...GeoParquet;
}
