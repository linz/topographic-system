import "@typespec/json-schema";
import "./land_use/cemetery.tsp";
import "./land_use/cycle_racetrack.tsp";
import "./land_use/dog_racetrack.tsp";
import "./land_use/golf_course.tsp";
import "./land_use/gravel_pit.tsp";
import "./land_use/horse_racetrack.tsp";
import "./land_use/landfill.tsp";
import "./land_use/mine.tsp";
import "./land_use/orchard.tsp";
import "./land_use/pumice_pit.tsp";
import "./land_use/quarry.tsp";
import "./land_use/racetrack.tsp";
import "./land_use/residential_area.tsp";
import "./land_use/restricted_area.tsp";
import "./land_use/rifle_range.tsp";
import "./land_use/showground.tsp";
import "./land_use/sportsfield.tsp";
import "./land_use/vehicle_racetrack.tsp";
import "./land_use/vineyard.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("land_use")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union land_use {
  cemetery: LandUseCemetery,
  cycle_racetrack: LandUseCycleRacetrack,
  dog_racetrack: LandUseDogRacetrack,
  golf_course: LandUseGolfCourse,
  gravel_pit: LandUseGravelPit,
  horse_racetrack: LandUseHorseRacetrack,
  landfill: LandUseLandfill,
  mine: LandUseMine,
  orchard: LandUseOrchard,
  pumice_pit: LandUsePumicePit,
  quarry: LandUseQuarry,
  racetrack: LandUseRacetrack,
  residential_area: LandUseResidentialArea,
  restricted_area: LandUseRestrictedArea,
  rifle_range: LandUseRifleRange,
  showground: LandUseShowground,
  sportsfield: LandUseSportsfield,
  vehicle_racetrack: LandUseVehicleRacetrack,
  vineyard: LandUseVineyard,
}

enum land_use_type {
  Cemetery: "cemetery",
  CycleRacetrack: "cycle_racetrack",
  DogRacetrack: "dog_racetrack",
  GolfCourse: "golf_course",
  GravelPit: "gravel_pit",
  HorseRacetrack: "horse_racetrack",
  Landfill: "landfill",
  Mine: "mine",
  Orchard: "orchard",
  PumicePit: "pumice_pit",
  Quarry: "quarry",
  Racetrack: "racetrack",
  ResidentialArea: "residential_area",
  RestrictedArea: "restricted_area",
  RifleRange: "rifle_range",
  Showground: "showground",
  Sportsfield: "sportsfield",
  Vineyard: "vineyard",
  VehicleRacetrack: "vehicle_racetrack",
}

enum land_use_subtype {
  Training: "training",
  Opencast: "opencast",
  Underground: "underground",
}

enum land_use_status {
  Dangerous: "dangerous",
  Disused: "disused",
  Old: "old",
}

enum substance_extracted {
  Bentonite: "bentonite",
  Clay: "clay",
  Coal: "coal",
  Gold: "gold",
  Gravel: "gravel",
  Ironsand: "ironsand",
  Lime: "lime",
  Limestone: "limestone",
  Metal: "metal",
  Quartz: "quartz",
  Scheelite: "scheelite",
  Shingle: "shingle",
  SilicaSand: "silica_sand",
  Silver: "silver",
  Stone: "stone",
  Zeolite: "zeolite",
}
