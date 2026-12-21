import "@typespec/json-schema";
import "./water_line/canal.tsp";
import "./water_line/drain.tsp";
import "./water_line/river.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("water_line")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union water_line {
  canal: WaterLineCanal,
  drain: WaterLineDrain,
  river: WaterLineRiver,
}
