import "@typespec/json-schema";
import "../common.tsp";

using TypeSpec.JsonSchema;
using TypeSpec.Versioning;

namespace Linz.Topography;

@jsonSchema("nztopo50_grid")
@extension("additionalProperties", false)
model nztopo50_grid {
  /** UUIDv7 of the feature */
  id: string;

  created_at: utcDateTime;
  updated_at: utcDateTime;

  /** The axis the line runs along. An `easting` line runs east–west, so its `value` is a northing. */
  direction: grid_direction;

  /** Position of the line in NZTM2000 (EPSG:2193) metres: a northing for an `easting` line, an easting for a `northing` line. */
  value: float64;

  metadata: string | null;
  ...GeoParquet;
}

/** An NZTM2000 (EPSG:2193) grid axis. */
enum grid_direction {
  Easting: "easting",
  Northing: "northing",
}
