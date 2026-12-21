import "@typespec/json-schema";
import "../../common.tsp";
import "../contour.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@extension("additionalProperties", false)
model ContourSupplementary {
  ...TopographicFeature;
  type: "supplementary";

  /**
   * Contour type, in order of precedence: `supplementary` (from the source `designated`),
   * `index` (elevation is a multiple of 100 m), otherwise `intermediate`.
   */
  /**
   * `depression` when the contour is a depression (from the source `nat_form`).
   */
  subtype: contour_subtype | null;

  elevation: int32 | null;
  theme: Theme.Relief;
  metadata: string | null;
  ...GeoParquet;
}
