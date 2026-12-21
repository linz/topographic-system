import "@typespec/json-schema";
import "./marine/mangrove.tsp";
import "./marine/reef.tsp";
import "./marine/rock.tsp";
import "./marine/shoal.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("marine")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union marine {
  mangrove: MarineMangrove,
  reef: MarineReef,
  rock: MarineRock,
  shoal: MarineShoal,
}
