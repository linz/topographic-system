import "@typespec/json-schema";
import "./water_point/soakhole.tsp";
import "./water_point/spring.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("water_point")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union water_point {
  soakhole: WaterPointSoakhole,
  spring: WaterPointSpring,
}

enum water_point_type {
  Soakhole: "soakhole",
  Spring: "spring",
}
