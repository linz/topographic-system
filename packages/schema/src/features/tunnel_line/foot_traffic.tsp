import "@typespec/json-schema";
import "../../common.tsp";
import "../tunnel_line.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model TunnelLineFootTraffic {
  ...TopographicFeature;
  type: "foot_traffic";
  subtype: "livestock" | null;
  construction_type: tunnel_construction_type | null;
  status: tunnel_status | null;
  name: string | null;
  theme: Theme.Transport;
  metadata: string | null;
  ...GeoParquet;
}
