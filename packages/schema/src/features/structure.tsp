import "@typespec/json-schema";
import "./structure/dry_dock.tsp";
import "./structure/fish_farm.tsp";
import "./structure/marine_farm.tsp";
import "./structure/reservoir.tsp";
import "./structure/siphon.tsp";
import "./structure/tank.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("structure")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union structure {
  dry_dock: StructureDryDock,
  fish_farm: StructureFishFarm,
  marine_farm: StructureMarineFarm,
  reservoir: StructureReservoir,
  siphon: StructureSiphon,
  tank: StructureTank,
}

enum structure_type {
  DryDock: "dry_dock",
  FishFarm: "fish_farm",
  MarineFarm: "marine_farm",
  Reservoir: "reservoir",
  Siphon: "siphon",
  Tank: "tank",
}

enum structure_subtype {
  Building: "building",
  Coal: "coal",
  Concrete: "concrete",
  Disused: "disused",
  Fuel: "fuel",
  Historic: "historic",
  Jetty: "jetty",
  Lake: "lake",
  Land: "land",
  Lighthouse: "lighthouse",
  Lime: "lime",
  Locked: "locked",
  MineVentilation: "mine_ventilation",
  Plane: "plane",
  PowerGeneration: "power_generation",
  Rock: "rock",
  Sea: "sea",
  Ship: "ship",
  SurgeChamber: "surge_chamber",
  TunnelVentilation: "tunnel_ventilation",
  Uncovered: "uncovered",
  Water: "water",
}

enum structure_tank_type {
  Covered: "covered",
  Uncovered: "uncovered",
  Water: "water",
  SurgeChamber: "surge_chamber",
}

enum structure_species {
  Mussels: "mussels",
  Salmon: "salmon",
}

enum structure_status {
  Closed: "closed",
  Dangerous: "dangerous",
  Derelict: "derelict",
  Disused: "disused",
  Historic: "historic",
  Locked: "locked",
  Old: "old",
  Private: "private",
  Remains: "remains",
  Ruins: "ruins",
  UnderConstruction: "under_construction",
}
