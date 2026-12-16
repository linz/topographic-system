import "@typespec/json-schema";
import "./trig_point/beaconed.tsp";
import "./trig_point/geodetic_mark.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("trig_point")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union trig_point {
  beaconed: TrigPointBeaconed,
  geodetic_mark: TrigPointGeodeticMark,
}
