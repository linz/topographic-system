import "@typespec/json-schema";
import "../common.tsp";
import "../features/contour.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("nztopo50_ice_contour")
@extension("additionalProperties", false)
model nztopo50_ice_contour {
  ...TopographicFeature;

  /** Contour type, copied from the intersecting contour feature. */
  type: contour_type;

  /** Contour subtype, copied from the intersecting contour feature. */
  subtype: contour_subtype | null;

  elevation: int32 | null;
  theme: Theme.Relief;

  /** UUID for the intersecting contour feature. */
  contour_id: string;

  /** UUID for the intersecting landcover feature. */
  landcover_id: string;

  metadata: string | null;
  ...GeoParquet;
}
