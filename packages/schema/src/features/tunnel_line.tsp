import "@typespec/json-schema";
import "./tunnel_line/cablecar.tsp";
import "./tunnel_line/foot_traffic.tsp";
import "./tunnel_line/livestock.tsp";
import "./tunnel_line/river.tsp";
import "./tunnel_line/train.tsp";
import "./tunnel_line/tram.tsp";
import "./tunnel_line/vehicle.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("tunnel_line")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union tunnel_line {
  cablecar: TunnelLineCablecar,
  foot_traffic: TunnelLineFootTraffic,
  livestock: TunnelLineLivestock,
  river: TunnelLineRiver,
  train: TunnelLineTrain,
  tram: TunnelLineTram,
  vehicle: TunnelLineVehicle,
}

enum tunnel_construction_type {
  Natural: "natural",
  Manmade: "manmade",
}

enum tunnel_type {
  Cablecar: "cablecar",
  FootTraffic: "foot_traffic",
  Livestock: "livestock",
  River: "river",
  Train: "train",
  Tram: "tram",
  Vehicle: "vehicle",
}

enum tunnel_status {
  Closed: "closed",
  Historic: "historic",
  Disused: "disused",
  Derelict: "derelict",
  UnderConstruction: "under_construction",
}
