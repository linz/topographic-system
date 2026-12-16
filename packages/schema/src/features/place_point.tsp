import "@typespec/json-schema";
import "./place_point/cave.tsp";
import "./place_point/grave.tsp";
import "./place_point/historic_site.tsp";
import "./place_point/monument.tsp";
import "./place_point/pa.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("place_point")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union place_point {
  cave: PlacePointCave,
  grave: PlacePointGrave,
  historic_site: PlacePointHistoricSite,
  monument: PlacePointMonument,
  pa: PlacePointPa,
}

enum place_type {
  Cave: "cave",
  Grave: "grave",
  HistoricSite: "historic_site",
  Monument: "monument",
  Pa: "pa",
}
