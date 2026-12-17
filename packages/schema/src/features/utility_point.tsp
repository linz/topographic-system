import "@typespec/json-schema";
import "./utility_point/gas_valve.tsp";
import "./utility_point/geo_bore.tsp";
import "./utility_point/pylon.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("utility_point")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union utility_point {
  gas_valve: UtilityPointGasValve,
  geo_bore: UtilityPointGeoBore,
  pylon: UtilityPointPylon,
}

enum utility_point_type {
  GasValve: "gas_valve",
  GeoBore: "geo_bore",
  Pylon: "pylon",
}
