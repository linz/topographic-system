import "@typespec/json-schema";
import "./land_cover/ice.tsp";
import "./land_cover/moraine.tsp";
import "./land_cover/moraine_wall.tsp";
import "./land_cover/mud.tsp";
import "./land_cover/sand.tsp";
import "./land_cover/scree.tsp";
import "./land_cover/shingle.tsp";
import "./land_cover/swamp.tsp";

using TypeSpec.JsonSchema;

namespace Linz.Topography;

@jsonSchema("land_cover")
@oneOf
@extension("type", "object")
@extension("discriminator", #{ propertyName: "type" })
union land_cover {
  ice: LandCoverIce,
  moraine: LandCoverMoraine,
  moraine_wall: LandCoverMoraineWall,
  mud: LandCoverMud,
  sand: LandCoverSand,
  scree: LandCoverScree,
  shingle: LandCoverShingle,
  swamp: LandCoverSwamp,
}

enum land_cover_type {
  Ice: "ice",
  Moraine: "moraine",
  MoraineWall: "moraine_wall",
  Mud: "mud",
  Sand: "sand",
  Scree: "scree",
  Shingle: "shingle",
  Swamp: "swamp",
}
