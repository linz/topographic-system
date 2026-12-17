import "@typespec/json-schema";
import "./relief_line/cliff_edge.tsp";
import "./relief_line/cutting_edge.tsp";
import "./relief_line/embankment.tsp";
import "./relief_line/rapid.tsp";
import "./relief_line/seawall.tsp";
import "./relief_line/slip_edge.tsp";
import "./relief_line/waterfall.tsp";
import "./relief_line/waterfall_edge.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("relief_line")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union relief_line {
  cliff_edge: ReliefLineCliffEdge,
  cutting_edge: ReliefLineCuttingEdge,
  embankment: ReliefLineEmbankment,
  rapid: ReliefLineRapid,
  seawall: ReliefLineSeawall,
  slip_edge: ReliefLineSlipEdge,
  waterfall: ReliefLineWaterfall,
  waterfall_edge: ReliefLineWaterfallEdge,
}

enum relief_line_type {
  CliffEdge: "cliff_edge",
  CuttingEdge: "cutting_edge",
  Embankment: "embankment",
  Rapid: "rapid",
  SlipEdge: "slip_edge",
  Waterfall: "waterfall",
  WaterfallEdge: "waterfall_edge",
  Seawall: "seawall",
}

enum relief_line_subtype {
  Causeway: "causeway",
  Stopbank: "stopbank",
}
