import "@typespec/json-schema";
import "../../common.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model TransportPointFord {
  ...TopographicFeature;
  type: "ford";
  name: string | null;
  theme: Theme.Transport;
  metadata: string | null;
  ...GeoParquet;
}
