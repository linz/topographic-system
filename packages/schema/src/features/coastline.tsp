import "@typespec/json-schema";
import "./coastline/coastline.tsp";
import "./coastline/water_confluence.tsp";
import "./coastline/wharf.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("coastline")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union coastline {
  coastline: CoastlineCoastline,
  water_confluence: CoastlineWaterConfluence,
  wharf: CoastlineWharf,
}
