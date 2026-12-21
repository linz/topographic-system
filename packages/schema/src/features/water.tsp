import "@typespec/json-schema";
import "./water/canal.tsp";
import "./water/lagoon.tsp";
import "./water/lake.tsp";
import "./water/moana.tsp";
import "./water/pond.tsp";
import "./water/river.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("water")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union water {
  canal: WaterCanal,
  lagoon: WaterLagoon,
  lake: WaterLake,
  moana: WaterMoana,
  pond: WaterPond,
  river: WaterRiver,
}

enum water_type {
  Canal: "canal",
  Drain: "drain",
  Lagoon: "lagoon",
  Lake: "lake",
  Moana: "moana",
  Pond: "pond",
  River: "river",
  Soakhole: "soakhole",
  Spring: "spring",
}

enum water_subtype {
  Evaporation: "evaporation",
  HydroElectric: "hydro_electric",
  IceSkating: "ice_skating",
  IndustrialWaste: "industrial_waste",
  Oil: "oil",
  Oxidation: "oxidation",
  Reservoir: "reservoir",
  Settling: "settling",
  Sewage: "sewage",
  SewageTreatment: "sewage_treatment",
  Sludge: "sludge",
}

enum water_perennial {
  Dry: "dry",
  Seasonal: "seasonal",
}

enum water_temperature_indicator {
  Cold: "cold",
  Hot: "hot",
}
