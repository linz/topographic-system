import "@typespec/json-schema";
import "./structure_point/beacon.tsp";
import "./structure_point/bivouac.tsp";
import "./structure_point/buoy.tsp";
import "./structure_point/chimney.tsp";
import "./structure_point/dredge.tsp";
import "./structure_point/flare.tsp";
import "./structure_point/floodgate.tsp";
import "./structure_point/gate.tsp";
import "./structure_point/ladder.tsp";
import "./structure_point/lighthouse.tsp";
import "./structure_point/mast.tsp";
import "./structure_point/radar_dome.tsp";
import "./structure_point/redoubt.tsp";
import "./structure_point/satellite_station.tsp";
import "./structure_point/shaft.tsp";
import "./structure_point/siphon.tsp";
import "./structure_point/stockyard.tsp";
import "./structure_point/tank.tsp";
import "./structure_point/tower.tsp";
import "./structure_point/well.tsp";
import "./structure_point/windmill.tsp";
import "./structure_point/wreck.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("structure_point")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union structure_point {
  beacon: StructurePointBeacon,
  bivouac: StructurePointBivouac,
  buoy: StructurePointBuoy,
  chimney: StructurePointChimney,
  dredge: StructurePointDredge,
  flare: StructurePointFlare,
  floodgate: StructurePointFloodgate,
  gate: StructurePointGate,
  ladder: StructurePointLadder,
  lighthouse: StructurePointLighthouse,
  mast: StructurePointMast,
  radar_dome: StructurePointRadarDome,
  redoubt: StructurePointRedoubt,
  satellite_station: StructurePointSatelliteStation,
  shaft: StructurePointShaft,
  siphon: StructurePointSiphon,
  stockyard: StructurePointStockyard,
  tank: StructurePointTank,
  tower: StructurePointTower,
  well: StructurePointWell,
  windmill: StructurePointWindmill,
  wreck: StructurePointWreck,
}

enum structure_point_type {
  Beacon: "beacon",
  Bivouac: "bivouac",
  Buoy: "buoy",
  Chimney: "chimney",
  Dredge: "dredge",
  Flare: "flare",
  Floodgate: "floodgate",
  Gate: "gate",
  Ladder: "ladder",
  Lighthouse: "lighthouse",
  Mast: "mast",
  RadarDome: "radar_dome",
  Redoubt: "redoubt",
  SatelliteStation: "satellite_station",
  Shaft: "shaft",
  Siphon: "siphon",
  Stockyard: "stockyard",
  Tank: "tank",
  Tower: "tower",
  Well: "well",
  Windmill: "windmill",
  Wreck: "wreck",
}
