import "@typespec/json-schema";
import "./structure_line/boatramp.tsp";
import "./structure_line/boom.tsp";
import "./structure_line/breakwater.tsp";
import "./structure_line/cableway_industrial.tsp";
import "./structure_line/cableway_people.tsp";
import "./structure_line/dam.tsp";
import "./structure_line/flume.tsp";
import "./structure_line/ladder.tsp";
import "./structure_line/marine_farm.tsp";
import "./structure_line/ski_lift.tsp";
import "./structure_line/ski_tow.tsp";
import "./structure_line/slipway.tsp";
import "./structure_line/spillway_edge.tsp";
import "./structure_line/walkwire.tsp";
import "./structure_line/water_race.tsp";
import "./structure_line/weir.tsp";
import "./structure_line/wharf.tsp";
import "./structure_line/wharf_edge.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("structure_line")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union structure_line {
  boatramp: StructureLineBoatramp,
  boom: StructureLineBoom,
  breakwater: StructureLineBreakwater,
  cableway_industrial: StructureLineCablewayIndustrial,
  cableway_people: StructureLineCablewayPeople,
  dam: StructureLineDam,
  flume: StructureLineFlume,
  ladder: StructureLineLadder,
  marine_farm: StructureLineMarineFarm,
  ski_lift: StructureLineSkiLift,
  ski_tow: StructureLineSkiTow,
  slipway: StructureLineSlipway,
  spillway_edge: StructureLineSpillwayEdge,
  walkwire: StructureLineWalkwire,
  water_race: StructureLineWaterRace,
  weir: StructureLineWeir,
  wharf: StructureLineWharf,
  wharf_edge: StructureLineWharfEdge,
}

enum structure_line_type {
  Boatramp: "boatramp",
  Boom: "boom",
  Breakwater: "breakwater",
  CablewayIndustrial: "cableway_industrial",
  CablewayPeople: "cableway_people",
  Dam: "dam",
  Flume: "flume",
  Ladder: "ladder",
  MarineFarm: "marine_farm",
  SkiLift: "ski_lift",
  SkiTow: "ski_tow",
  Slipway: "slipway",
  SpillwayEdge: "spillway_edge",
  Walkwire: "walkwire",
  WaterRace: "water_race",
  Weir: "weir",
  Wharf: "wharf",
  WharfEdge: "wharf_edge",
}
