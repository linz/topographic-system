import "@typespec/json-schema";
import "../../common.tsp";
import "../relief_line.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model ReliefLineWaterfallEdge {
  ...TopographicFeature;
  type: "waterfall_edge";
  subtype: relief_line_subtype | null;
  name: string | null;
  height: float64 | null;
  theme: Theme.Relief;
  metadata: string | null;
  ...GeoParquet;
}
