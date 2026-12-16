import "@typespec/json-schema";
import "./relief/rapid.tsp";
import "./relief/waterfall.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("relief")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union relief {
  rapid: ReliefRapid,
  waterfall: ReliefWaterfall,
}
