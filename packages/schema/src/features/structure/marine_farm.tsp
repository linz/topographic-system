import "@typespec/json-schema";
import "../../common.tsp";
import "../structure.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model StructureMarineFarm {
  ...TopographicFeature;
  type: "marine_farm";
  subtype: structure_subtype | null;
  lid_type: "covered" | null;
  tank_type: structure_tank_type | null;
  species: structure_species | null;
  status: structure_status | null;
  name: string | null;
  theme: Theme.Structures;
  metadata: string | null;
  ...GeoParquet;
}
