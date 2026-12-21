import "@typespec/json-schema";
import "./land_cover_point/cemetery.tsp";
import "./land_cover_point/fumarole.tsp";
import "./land_cover_point/rock_outcrop.tsp";
import "./land_cover_point/swamp.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("land_cover_point")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union land_cover_point {
  cemetery: LandCoverPointCemetery,
  fumarole: LandCoverPointFumarole,
  rock_outcrop: LandCoverPointRockOutcrop,
  swamp: LandCoverPointSwamp,
}

enum rock_outcrop_subtype {
  SmallRockOutcrop: "small_rock_outcrop",
  LargeRockOutcrop: "large_rock_outcrop",
  LargeBoulder: "large_boulder",
}
