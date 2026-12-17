import "@typespec/json-schema";
import "../../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model TransportPointHelipad {
  ...TopographicFeature;
  type: "helipad";
  name: string | null;
  theme: Theme.Transport;
  metadata: string | null;
  ...GeoParquet;
}
