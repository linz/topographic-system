import "@typespec/json-schema";
import "./vegetation/exotic.tsp";
import "./vegetation/native.tsp";
import "./vegetation/scattered_scrub.tsp";
import "./vegetation/scrub.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("vegetation")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union vegetation {
  exotic: VegetationExotic,
  native: VegetationNative,
  scattered_scrub: VegetationScatteredScrub,
  scrub: VegetationScrub,
}

enum vegetation_subtype {
  Coniferous: "coniferous",
  NonConiferous: "non-coniferous",
}
