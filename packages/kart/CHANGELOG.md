# Changelog

## [0.10.0](https://github.com/linz/topographic-system/compare/topographic-system-kart-v0.9.0...topographic-system-kart-v0.10.0) (2026-12-11)


### Features

* add a font family and style linter ([#189](https://github.com/linz/topographic-system/issues/189)) ([ba1ef9a](https://github.com/linz/topographic-system/commit/ba1ef9af9341ca9a1ad1013ffc54c5452ba73278))
* add copy and link modes for asset downloader ([#368](https://github.com/linz/topographic-system/issues/368)) ([117a94c](https://github.com/linz/topographic-system/commit/117a94c082888901d8c5e7af4f5c239473b37022))
* add kart-import to kart container BM-1990 ([#469](https://github.com/linz/topographic-system/issues/469)) ([9cf1df3](https://github.com/linz/topographic-system/commit/9cf1df37ad3b9e55291b8f34d34f742a3e3f555c))
* add lint rule to validate svg paths all exist ([#328](https://github.com/linz/topographic-system/issues/328)) ([06c680f](https://github.com/linz/topographic-system/commit/06c680fecf902d97e2fbc30d3a5f579e487d117e))
* add local cache to reusue assets across map production run ([#175](https://github.com/linz/topographic-system/issues/175)) ([6076b87](https://github.com/linz/topographic-system/commit/6076b87c0c3030c600cb3bf7ad1ad533bdc7babb))
* **data-prep:** Generate coastline polygons layer. BM-1731 ([#265](https://github.com/linz/topographic-system/issues/265)) ([2560b70](https://github.com/linz/topographic-system/commit/2560b70ae7ae8450cc7c0e06ddb29583c2a2abfc))
* **data-prep:** Refactorying the data prepare clis and sea polygons cli. BM-1802 ([#334](https://github.com/linz/topographic-system/issues/334)) ([42a583d](https://github.com/linz/topographic-system/commit/42a583dca37478216475311105c357e76ca57258))
* ensure datasets exists BM-1707 ([#401](https://github.com/linz/topographic-system/issues/401)) ([f0120a4](https://github.com/linz/topographic-system/commit/f0120a4717217766f679b689428f4529b6b04cea))
* export github annotation for lint errors BM-1707 ([#400](https://github.com/linz/topographic-system/issues/400)) ([cb9aa82](https://github.com/linz/topographic-system/commit/cb9aa8230601a9f67d185cf19f89ae2c8ea89eae))
* export into parquet by default ([#428](https://github.com/linz/topographic-system/issues/428)) ([fccc44a](https://github.com/linz/topographic-system/commit/fccc44a68077ece1bb613c57b4d883736dbfac3a))
* include stac extensions and their types ([#392](https://github.com/linz/topographic-system/issues/392)) ([6e66013](https://github.com/linz/topographic-system/commit/6e66013187f7ebcac195dbb00b8243aa0ed48cb7))
* **kart-import:** support git repos BM-1800 ([#268](https://github.com/linz/topographic-system/issues/268)) ([aded9e2](https://github.com/linz/topographic-system/commit/aded9e29c4af1060596fbe17c323f19c5c7a407d))
* **kart:** drop fid from gpkg for parquet BM-1717 ([#203](https://github.com/linz/topographic-system/issues/203)) ([ad253f6](https://github.com/linz/topographic-system/commit/ad253f6cc78dbfe03214a412e086ab3d1a6bf6c2))
* **kart:** Update kart flow to use stac push. BM-1625 ([#120](https://github.com/linz/topographic-system/issues/120)) ([ba04f4f](https://github.com/linz/topographic-system/commit/ba04f4f7224cc014b222b73b754cd2c2d1413b1d))
* **kart:** Update schema validation to support fgb files. BM-1988 ([#484](https://github.com/linz/topographic-system/issues/484)) ([e035c3a](https://github.com/linz/topographic-system/commit/e035c3a7b56d5fe4bba82874905fb90e46330c2b))
* lint qgis project file BM-1516 ([#117](https://github.com/linz/topographic-system/issues/117)) ([fcebbc8](https://github.com/linz/topographic-system/commit/fcebbc89098e07ebf734363fdf7dababd1b17e4a))
* make kart-import ready to run on Argo BM-1989 ([#474](https://github.com/linz/topographic-system/issues/474)) ([6b66cc9](https://github.com/linz/topographic-system/commit/6b66cc9c8b68f8d19d846a2eb06f20bb46682f05))
* **map:** Filter catalog for data by the github commit sha. BM-1849 ([#356](https://github.com/linz/topographic-system/issues/356)) ([83aeafb](https://github.com/linz/topographic-system/commit/83aeafb4098b375e64c6b7f79e6f2a23fdb6d5a1))
* **map:** Resolve STAC inconsistencies across the codebase. BM-1578 ([#87](https://github.com/linz/topographic-system/issues/87)) ([9e09afc](https://github.com/linz/topographic-system/commit/9e09afc26ff5754bd17ef6688e897029e767d142))
* **map:** Stac push command to copy stac files and assets with storage stategy. BM-1619 ([#114](https://github.com/linz/topographic-system/issues/114)) ([9d1dc2f](https://github.com/linz/topographic-system/commit/9d1dc2f6ec198a6c821dd6243fd66abb6f105c92))
* package fonts with QGIS projects ([#182](https://github.com/linz/topographic-system/issues/182)) ([ea2f25f](https://github.com/linz/topographic-system/commit/ea2f25f519a0875b244eb950060fedddb82839e7))
* parquet schema validator ([#129](https://github.com/linz/topographic-system/issues/129)) ([3842d81](https://github.com/linz/topographic-system/commit/3842d81a5d645ff85770b9fa8bb29d31a04326fa))
* read kart metadata when exporting ([#390](https://github.com/linz/topographic-system/issues/390)) ([62df599](https://github.com/linz/topographic-system/commit/62df599d4e077afb9a47167decf54b4668c02db5))
* remove references to qgis layer names ([#233](https://github.com/linz/topographic-system/issues/233)) ([21c5fb8](https://github.com/linz/topographic-system/commit/21c5fb8d0d9999c1f5d09ea82bc540564def3160))
* rock line kart wiring BM-1653 ([#212](https://github.com/linz/topographic-system/issues/212)) ([f4066c4](https://github.com/linz/topographic-system/commit/f4066c4f829b58397f68699fc01b6993e6189252))
* **shared:** Add concurrency parameter for all the clis that have limit queue. BM-1599 ([#126](https://github.com/linz/topographic-system/issues/126)) ([0f7d32c](https://github.com/linz/topographic-system/commit/0f7d32c79445ee0870c7b131e4581733ce675736))
* **shared:** Implement download manager to avoid multiple downloading. BM-1604 ([#132](https://github.com/linz/topographic-system/issues/132)) ([df52b13](https://github.com/linz/topographic-system/commit/df52b1374475af0cb8fe7d0dd00ede7f6eb7f4d6))
* store schema information per dataset ([#457](https://github.com/linz/topographic-system/issues/457)) ([bf6a814](https://github.com/linz/topographic-system/commit/bf6a814cbfa35f7c22858ce62c526cc771a71905))
* store versioned schemas in s3 ([#454](https://github.com/linz/topographic-system/issues/454)) ([8503edd](https://github.com/linz/topographic-system/commit/8503eddb5d5a2a53ff2166b59ac062198e2a222b))
* support discriminator fields on unions ([#490](https://github.com/linz/topographic-system/issues/490)) ([b44d562](https://github.com/linz/topographic-system/commit/b44d562dd980582c731090bcf81d1259a7083731))
* use kart meta to determine schema ([#465](https://github.com/linz/topographic-system/issues/465)) ([90ea3a8](https://github.com/linz/topographic-system/commit/90ea3a88cef6e61cf008f2a23f3ce76c6b6ca31b))
* use path-encoding and path-levels ([#436](https://github.com/linz/topographic-system/issues/436)) ([84dc5c1](https://github.com/linz/topographic-system/commit/84dc5c17cbb2b9e1980953dbec53755425220840))
* validate parquet against schema BM-1541 ([#146](https://github.com/linz/topographic-system/issues/146)) ([a253b23](https://github.com/linz/topographic-system/commit/a253b23178e44bd207c7dede4cdd920dc760501d))


### Bug Fixes

* **data-prep:** Update the schema name in data-prep to match the new filename ([#341](https://github.com/linz/topographic-system/issues/341)) ([cd084ce](https://github.com/linz/topographic-system/commit/cd084ceaf9b09720d80a988185728b66b501e2ff))
* disable validation over geometries ([#155](https://github.com/linz/topographic-system/issues/155)) ([9e8af2f](https://github.com/linz/topographic-system/commit/9e8af2f6e94ad5eb891f0002dc18ffbf559d96ba))
* Fix the collection json schema to match v2.0 ([#463](https://github.com/linz/topographic-system/issues/463)) ([d155557](https://github.com/linz/topographic-system/commit/d1555572178d2a7d804de2bca32ca539d6705013))
* ice contour schema update ([#241](https://github.com/linz/topographic-system/issues/241)) ([f0a67d3](https://github.com/linz/topographic-system/commit/f0a67d387fd27f482841006019e0a086aeb4d3a3))
* ice_contour add stac table and extents BM-1648 ([#136](https://github.com/linz/topographic-system/issues/136)) ([8a35311](https://github.com/linz/topographic-system/commit/8a353114dea18cb63c99abf8a7351985bcd40d41))
* **kart:** clearer schema validation error summaries BM-1742 ([#202](https://github.com/linz/topographic-system/issues/202)) ([cb6c2a0](https://github.com/linz/topographic-system/commit/cb6c2a034b748625f69b64ebcbf97027abd4eff1))
* **kart:** export datasets that exist at the target ref BM-1735 ([#198](https://github.com/linz/topographic-system/issues/198)) ([d603233](https://github.com/linz/topographic-system/commit/d603233dab5ae6fba70429aec191f0a9459b8357))
* **kart:** more robust feature counts BM-1734 ([#199](https://github.com/linz/topographic-system/issues/199)) ([4be686d](https://github.com/linz/topographic-system/commit/4be686d3441e98d856040ff88cae42849870561d))
* keep source projection of incoming data BM-1779 ([#235](https://github.com/linz/topographic-system/issues/235)) ([661cd62](https://github.com/linz/topographic-system/commit/661cd622478934dc3cf0ba2834d248a88adb997d))
* lint multiple files ([#394](https://github.com/linz/topographic-system/issues/394)) ([506f50a](https://github.com/linz/topographic-system/commit/506f50aba73ec8a80b93a1c1330f0b40830f1781))
* lint qgis wms connections BM-1516 ([#121](https://github.com/linz/topographic-system/issues/121)) ([c6653e9](https://github.com/linz/topographic-system/commit/c6653e9f50db5ec3de9624d3b0ee756bc8505c46))
* **map:** Fix the downloader to get asset with correct path. ([#137](https://github.com/linz/topographic-system/issues/137)) ([38ce63f](https://github.com/linz/topographic-system/commit/38ce63f45fd94edcdbb8c9003758c8dea8b8dc2e))
* remove incomplete stac creation implementation ([#499](https://github.com/linz/topographic-system/issues/499)) ([a7c3a31](https://github.com/linz/topographic-system/commit/a7c3a312f18762320f10cccb158b1f725337cf06))
* reproject geojson diff and collect validation artifacts BM-1861 ([#370](https://github.com/linz/topographic-system/issues/370)) ([d221e0b](https://github.com/linz/topographic-system/commit/d221e0b200259d65aebed011f39f45c62d2170ab))
* skip diffs for many features BM-1775 ([#222](https://github.com/linz/topographic-system/issues/222)) ([38a7816](https://github.com/linz/topographic-system/commit/38a78163633d5cd348924c543a0fb7b44e87c707))
* truncate long diffs BM-1603 ([#109](https://github.com/linz/topographic-system/issues/109)) ([9d754ae](https://github.com/linz/topographic-system/commit/9d754ae0b812fc439218e7a970e7b82479b34634))
* use canonical link in ice contours ([#230](https://github.com/linz/topographic-system/issues/230)) ([558e98d](https://github.com/linz/topographic-system/commit/558e98d304e459d099321f5fb72d3c3935a33e5f))
* use NZGD2000 projection BM-1664 ([#142](https://github.com/linz/topographic-system/issues/142)) ([3ad9d68](https://github.com/linz/topographic-system/commit/3ad9d68844d69dc3a722b6c376729e471a675a16))
* use pull request head commit hash BM-1850 ([#352](https://github.com/linz/topographic-system/issues/352)) ([88eb9cc](https://github.com/linz/topographic-system/commit/88eb9cc11b4f95b3c1514f3c2771292b8ae2a83d))
* validation run fixes BM-1834 ([#322](https://github.com/linz/topographic-system/issues/322)) ([c608fa9](https://github.com/linz/topographic-system/commit/c608fa957f2297c8e65acd7a61f147a8a649a941))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * @linzjs/topographic-system-shared bumped from ^0.8.0 to ^0.9.0
    * @linzjs/topographic-system-stac bumped from ^0.7.0 to ^1.0.0

## [0.9.0](https://github.com/linz/topographic-system/compare/topographic-system-kart-v0.8.0...topographic-system-kart-v0.9.0) (2026-04-01)


### Features

* add initial test data for `feature_not_on_layers` and `feature_in_layers` BM-1592 ([#102](https://github.com/linz/topographic-system/issues/102)) ([73f2219](https://github.com/linz/topographic-system/commit/73f2219686daf263a91258f379b76b6d557f2d21))
* data-prep script improvements BM-1571 ([#98](https://github.com/linz/topographic-system/issues/98)) ([33bad88](https://github.com/linz/topographic-system/commit/33bad88bd456aea36936e87557ae7b3c591742c5))


### Bug Fixes

* avoid kart opening a browser window BM-1598 ([#104](https://github.com/linz/topographic-system/issues/104)) ([bc8f044](https://github.com/linz/topographic-system/commit/bc8f044fea82d41c57ab9595e9b00799b4bca252))
* kart text diff output to stdout fails BM-1603 ([#106](https://github.com/linz/topographic-system/issues/106)) ([b16314f](https://github.com/linz/topographic-system/commit/b16314f1fd26215d1a32e260558f454620748066))

## [0.8.0](https://github.com/linz/topographic-system/compare/topographic-system-kart-v0.7.0...topographic-system-kart-v0.8.0) (2026-03-26)


### Features

* add logger statements to surface a command's runtime status BM-1584 ([#89](https://github.com/linz/topographic-system/issues/89)) ([94194a7](https://github.com/linz/topographic-system/commit/94194a7941da847c39b49e4be5b47637c99b7b4e))


### Bug Fixes

* kart to use geometry column name BM-1588 ([#100](https://github.com/linz/topographic-system/issues/100)) ([2eb545d](https://github.com/linz/topographic-system/commit/2eb545d4b54e37b71d46d1c5d1bbb3c54ef8887d))
* make the integration tests run the same ([#96](https://github.com/linz/topographic-system/issues/96)) ([ab7787d](https://github.com/linz/topographic-system/commit/ab7787d3de114f7e28c216ece8b97c1fb687647d))

## [0.7.0](https://github.com/linz/topographic-system/compare/topographic-system-kart-v0.6.0...topographic-system-kart-v0.7.0) (2026-03-22)


### Features

* instrument kart cli ([#79](https://github.com/linz/topographic-system/issues/79)) ([f132b3d](https://github.com/linz/topographic-system/commit/f132b3db0eafde1312d4a3e9b41b0f9f4e9a3231))
* kart flow implementation BM-1494 ([#86](https://github.com/linz/topographic-system/issues/86)) ([355ef1f](https://github.com/linz/topographic-system/commit/355ef1fbdd0be2ff7c73c9e33685c5cc6695b070))
* otel action ([#81](https://github.com/linz/topographic-system/issues/81)) ([bac740a](https://github.com/linz/topographic-system/commit/bac740a672952f611b08508e7e08f2778b9d323b))


### Bug Fixes

* STAC `latest` collection and assets BM-1507 ([#88](https://github.com/linz/topographic-system/issues/88)) ([cd02e56](https://github.com/linz/topographic-system/commit/cd02e5660dd94b1ed7ef626f14ba85a05acfeac6))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * @linzjs/topographic-system-shared bumped from ^0.7.0 to ^0.8.0

## [0.6.0](https://github.com/linz/topographic-system/compare/topographic-system-kart-v0.5.0...topographic-system-kart-v0.6.0) (2026-03-12)


### Features

* shared data release workflow for data repositories BM-1494 ([#59](https://github.com/linz/topographic-system/issues/59)) ([7c5704e](https://github.com/linz/topographic-system/commit/7c5704e868e96de6f346bb92ac3ba26d6205a5ce))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * @linzjs/topographic-system-shared bumped from ^0.6.0 to ^0.7.0

## [0.5.0](https://github.com/linz/topographic-system/compare/topographic-system-kart-v0.4.0...topographic-system-kart-v0.5.0) (2026-03-10)


### Features

* data prep stac generation BM-1499 ([#50](https://github.com/linz/topographic-system/issues/50)) ([5249ca6](https://github.com/linz/topographic-system/commit/5249ca64814db7456abd527c9e695c526593572f))
* use action-kart v0.4.0 ([#70](https://github.com/linz/topographic-system/issues/70)) ([c46dcd2](https://github.com/linz/topographic-system/commit/c46dcd2236a5278a0f09ea0474f185556a5fbd6f))


### Bug Fixes

* correct command usage ([#63](https://github.com/linz/topographic-system/issues/63)) ([ba63f34](https://github.com/linz/topographic-system/commit/ba63f34798185eeb0c94d929e1aaea2d27479357))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * @linzjs/topographic-system-shared bumped from ^0.5.0 to ^0.6.0

## [0.4.0](https://github.com/linz/topographic-system/compare/topographic-system-kart-v0.3.1...topographic-system-kart-v0.4.0) (2026-03-02)


### Features

* Data validation wrapper BM-1519 ([#52](https://github.com/linz/topographic-system/issues/52)) ([7985e9c](https://github.com/linz/topographic-system/commit/7985e9ca0bb8bfb69f3929748694ccf8504445ce))
* **data-prep:** data preparation of contour with landcover BM-1498 ([#45](https://github.com/linz/topographic-system/issues/45)) ([43bc351](https://github.com/linz/topographic-system/commit/43bc35160139aadfafe12953f90a7f396e1f5d0d))
* **kart:** create geoparquet files from kart gpkg export BM-1480 ([#33](https://github.com/linz/topographic-system/issues/33)) ([0990be5](https://github.com/linz/topographic-system/commit/0990be570195c233ebfb04ba5f7a2f769c1eedf9))
* **kart:** extract data from kart repo to gpkg BM-1447 ([#17](https://github.com/linz/topographic-system/issues/17)) ([0e13c2f](https://github.com/linz/topographic-system/commit/0e13c2f37f460ceee0eb2a6d6403e1e13abdfef4))
* **kart:** only export changed datasets BM-1479 ([#28](https://github.com/linz/topographic-system/issues/28)) ([6617ea4](https://github.com/linz/topographic-system/commit/6617ea4e81956dc6d2fbfcf78a0bc42ae3055e1e))
* python package to validate topographic data BM-1518 ([#44](https://github.com/linz/topographic-system/issues/44)) ([908e2cb](https://github.com/linz/topographic-system/commit/908e2cb7647e651fa4f17f42f1c6b41b088d911d))
* stac metadata from parquet BM-1511 ([#40](https://github.com/linz/topographic-system/issues/40)) ([8c6256b](https://github.com/linz/topographic-system/commit/8c6256bf938e0ad70ac4357a0e8ffd8be0b83836))
* Visual diff in PR BM-1424 ([#21](https://github.com/linz/topographic-system/issues/21)) ([9f0e004](https://github.com/linz/topographic-system/commit/9f0e00458954daa2f7bc06cf35420cd57f14a7a5))


### Bug Fixes

* correct typescript monorepo structure ([#54](https://github.com/linz/topographic-system/issues/54)) ([9f5e3c0](https://github.com/linz/topographic-system/commit/9f5e3c0d88963794f4f504d07776c6bdba32c3f8))
* **kart:** do not use kart helper BM-1492 ([#36](https://github.com/linz/topographic-system/issues/36)) ([709e2ce](https://github.com/linz/topographic-system/commit/709e2ce546480ba2b62f5afad723c3f4d41ddee2))
* **shared:** mulitple package-lock json in shared causes diverged imports. ([#42](https://github.com/linz/topographic-system/issues/42)) ([71f27d7](https://github.com/linz/topographic-system/commit/71f27d7d66b9681b746a3458f59bfb0dd2e9387e))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * @linzjs/topographic-system-shared bumped from ^0.4.0 to ^0.5.0

## [0.3.1](https://github.com/linz/topographic-system/compare/kart-v0.3.0...kart-v0.3.1) (2026-01-28)


### Bug Fixes

* **kart:** do not use kart helper BM-1492 ([#36](https://github.com/linz/topographic-system/issues/36)) ([709e2ce](https://github.com/linz/topographic-system/commit/709e2ce546480ba2b62f5afad723c3f4d41ddee2))

## [0.3.0](https://github.com/linz/topographic-system/compare/kart-v0.2.0...kart-v0.3.0) (2026-01-26)


### Features

* **kart:** create geoparquet files from kart gpkg export BM-1480 ([#33](https://github.com/linz/topographic-system/issues/33)) ([0990be5](https://github.com/linz/topographic-system/commit/0990be570195c233ebfb04ba5f7a2f769c1eedf9))
* **kart:** only export changed datasets BM-1479 ([#28](https://github.com/linz/topographic-system/issues/28)) ([6617ea4](https://github.com/linz/topographic-system/commit/6617ea4e81956dc6d2fbfcf78a0bc42ae3055e1e))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * @topographic-system/shared bumped from file:../shared to 0.4.0

## [0.2.0](https://github.com/linz/topographic-system/compare/kart-v0.1.0...kart-v0.2.0) (2026-01-13)


### Features

* **kart:** extract data from kart repo to gpkg BM-1447 ([#17](https://github.com/linz/topographic-system/issues/17)) ([0e13c2f](https://github.com/linz/topographic-system/commit/0e13c2f37f460ceee0eb2a6d6403e1e13abdfef4))
* Visual diff in PR BM-1424 ([#21](https://github.com/linz/topographic-system/issues/21)) ([9f0e004](https://github.com/linz/topographic-system/commit/9f0e00458954daa2f7bc06cf35420cd57f14a7a5))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * @topographic-system/shared bumped from file:../shared to 0.3.0
