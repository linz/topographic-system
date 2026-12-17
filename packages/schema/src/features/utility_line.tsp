import "@typespec/json-schema";
import "./utility_line/pipeline.tsp";
import "./utility_line/powerline.tsp";
import "./utility_line/telephone.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("utility_line")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union utility_line {
  pipeline: UtilityLinePipeline,
  powerline: UtilityLinePowerline,
  telephone: UtilityLineTelephone,
}

enum utility_subtype {
  Ironsand: "ironsand",
  Sewage: "sewage",
  Steam: "steam",
  Water: "water",
}

enum utility_supporttype {
  Pole: "pole",
  Pylon: "pylon",
}

enum utility_visibility {
  Underground: "underground",
}
