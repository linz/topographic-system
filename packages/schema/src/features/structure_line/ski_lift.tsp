import "@typespec/json-schema";
import "../../common.tsp";
import "../structure.tsp";
import "../structure_line.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model StructureLineSkiLift {
  ...TopographicFeature;
  type: "ski_lift";
  subtype: structure_subtype | null;
  species: structure_species | null;
  status: structure_status | null;
  name: string | null;
  theme: Theme.Structures;
  metadata: string | null;
  ...GeoParquet;
}
