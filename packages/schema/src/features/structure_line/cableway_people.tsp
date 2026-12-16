import "@typespec/json-schema";
import "../../common.tsp";
import "../structure.tsp";
import "../structure_line.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model StructureLineCablewayPeople {
  ...TopographicFeature;
  type: "cableway_people";
  subtype: structure_subtype | null;
  species: structure_species | null;
  status: structure_status | null;
  name: string | null;
  theme: Theme.Structures;
  metadata: string | null;
  ...GeoParquet;
}
