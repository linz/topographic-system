import "@typespec/json-schema";
import "./transport_point/ford.tsp";
import "./transport_point/helipad.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("transport_point")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union transport_point {
  ford: TransportPointFord,
  helipad: TransportPointHelipad,
}
