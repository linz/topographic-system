import "@typespec/json-schema";
import "./contour/index.tsp";
import "./contour/intermediate.tsp";
import "./contour/supplementary.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("contour")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union contour {
  index: ContourIndex,
  intermediate: ContourIntermediate,
  supplementary: ContourSupplementary,
}

enum contour_type {
  Intermediate: "intermediate",
  Index: "index",
  Supplementary: "supplementary",
}

enum contour_subtype {
  Depression: "depression",
}
