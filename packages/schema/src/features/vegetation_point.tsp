import "@typespec/json-schema";
import "./vegetation_point/scattered_scrub.tsp";
import "./vegetation_point/tree.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("vegetation_point")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union vegetation_point {
  scattered_scrub: VegetationPointScatteredScrub,
  tree: VegetationPointTree,
}
