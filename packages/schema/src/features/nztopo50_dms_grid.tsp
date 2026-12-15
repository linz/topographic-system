import "./nztopo50_grid.tsp";
using TypeSpec.JsonSchema;
using TypeSpec.Versioning;

namespace Linz.Topography;

@jsonSchema("nztopo50_dms_grid")
@extension("additionalProperties", false)
model nztopo50_dms_grid {
  /** UUIDv7 of the feature */
  id: string;

  created_at: utcDateTime;
  updated_at: utcDateTime;

  /**
   * The axis the line runs along. A `longitude` line runs east–west (a parallel), so its `value` is a latitude.
   * Note this is the reverse of the usual "line of longitude", which means a meridian.
   */
  direction: dms_direction;

  /** Position of the line in WGS84 (EPSG:4326) decimal degrees: a latitude for a `longitude` line, a longitude for a `latitude` line. */
  value: float64;

  metadata: string | null;
  ...GeoParquet;
}

/** A WGS84 (EPSG:4326) axis. */
enum dms_direction {
  Latitude: "latitude",
  Longitude: "longitude",
}
