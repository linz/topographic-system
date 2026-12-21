import "@typespec/json-schema";
import "./land_use_line/cycle_racetrack.tsp";
import "./land_use_line/dog_racetrack.tsp";
import "./land_use_line/horse_racetrack.tsp";
import "./land_use_line/racetrack.tsp";
import "./land_use_line/vehicle_racetrack.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("land_use_line")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union land_use_line {
  cycle_racetrack: LandUseLineCycleRacetrack,
  dog_racetrack: LandUseLineDogRacetrack,
  horse_racetrack: LandUseLineHorseRacetrack,
  racetrack: LandUseLineRacetrack,
  vehicle_racetrack: LandUseLineVehicleRacetrack,
}
