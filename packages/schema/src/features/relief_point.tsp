import "@typespec/json-schema";
import "./relief_point/height.tsp";
import "./relief_point/saddle.tsp";
import "./relief_point/sinkhole.tsp";
import "./relief_point/waterfall.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("relief_point")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union relief_point {
  height: ReliefPointHeight,
  saddle: ReliefPointSaddle,
  sinkhole: ReliefPointSinkhole,
  waterfall: ReliefPointWaterfall,
}

enum relief_point_type {
  Height: "height",
  Saddle: "saddle",
  Sinkhole: "sinkhole",
  Waterfall: "waterfall",
}
