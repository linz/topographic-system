# Changelog

## 1.0.0 (2026-12-16)


### Features

* add a versioned typespec emitter for both parquet and typescript ([#452](https://github.com/linz/topographic-system/issues/452)) ([a245f8a](https://github.com/linz/topographic-system/commit/a245f8a5176759a06750f9b0d45f4a19d702d9e2))
* add copy and link modes for asset downloader ([#368](https://github.com/linz/topographic-system/issues/368)) ([117a94c](https://github.com/linz/topographic-system/commit/117a94c082888901d8c5e7af4f5c239473b37022))
* count resolver resolutions ([#367](https://github.com/linz/topographic-system/issues/367)) ([22e8ce4](https://github.com/linz/topographic-system/commit/22e8ce422ee02c3ab38c3dcb3246b60a111e80bd))
* include cache control headers when writing assets to s3 ([#159](https://github.com/linz/topographic-system/issues/159)) ([a205516](https://github.com/linz/topographic-system/commit/a20551665bd91061531e97205fdfd69901ce842a))
* include stac extensions and their types ([#392](https://github.com/linz/topographic-system/issues/392)) ([6e66013](https://github.com/linz/topographic-system/commit/6e66013187f7ebcac195dbb00b8243aa0ed48cb7))
* **kart:** Update kart flow to use stac push. BM-1625 ([#120](https://github.com/linz/topographic-system/issues/120)) ([ba04f4f](https://github.com/linz/topographic-system/commit/ba04f4f7224cc014b222b73b754cd2c2d1413b1d))
* make it much easier to export a map from a running .qgs project ([#403](https://github.com/linz/topographic-system/issues/403)) ([dda5597](https://github.com/linz/topographic-system/commit/dda5597f22272a84cb7f53b285b2a86ebed75e55))
* **map:** Filter catalog for data by the github commit sha. BM-1849 ([#356](https://github.com/linz/topographic-system/issues/356)) ([83aeafb](https://github.com/linz/topographic-system/commit/83aeafb4098b375e64c6b7f79e6f2a23fdb6d5a1))
* **map:** Resolve STAC inconsistencies across the codebase. BM-1578 ([#87](https://github.com/linz/topographic-system/issues/87)) ([9e09afc](https://github.com/linz/topographic-system/commit/9e09afc26ff5754bd17ef6688e897029e767d142))
* **map:** Stac push command to copy stac files and assets with storage stategy. BM-1619 ([#114](https://github.com/linz/topographic-system/issues/114)) ([9d1dc2f](https://github.com/linz/topographic-system/commit/9d1dc2f6ec198a6c821dd6243fd66abb6f105c92))
* **map:** support multiple asset  exports ([#359](https://github.com/linz/topographic-system/issues/359)) ([180518c](https://github.com/linz/topographic-system/commit/180518ca20b3ae639ce940a6605090d9e893a32b))
* **map:** Update stac links to relativePath. ([#165](https://github.com/linz/topographic-system/issues/165)) ([394c3a2](https://github.com/linz/topographic-system/commit/394c3a2812932594f1c78e9ec69260c197b86335))
* package fonts with QGIS projects ([#182](https://github.com/linz/topographic-system/issues/182)) ([ea2f25f](https://github.com/linz/topographic-system/commit/ea2f25f519a0875b244eb950060fedddb82839e7))
* remove references to qgis layer names ([#233](https://github.com/linz/topographic-system/issues/233)) ([21c5fb8](https://github.com/linz/topographic-system/commit/21c5fb8d0d9999c1f5d09ea82bc540564def3160))
* **shared:** Add concurrency parameter for all the clis that have limit queue. BM-1599 ([#126](https://github.com/linz/topographic-system/issues/126)) ([0f7d32c](https://github.com/linz/topographic-system/commit/0f7d32c79445ee0870c7b131e4581733ce675736))


### Bug Fixes

* ensure canoical links are set when pushing stac items ([#329](https://github.com/linz/topographic-system/issues/329)) ([3a22722](https://github.com/linz/topographic-system/commit/3a2272295a4b44add080f718fae33367af5ce57e))
* increase default retry logic ([#389](https://github.com/linz/topographic-system/issues/389)) ([8519ee8](https://github.com/linz/topographic-system/commit/8519ee8075154456d1adbb06d0d690a0b6c4bbf7))
* limit the title for stac documents to be easier browse ([#501](https://github.com/linz/topographic-system/issues/501)) ([3fc5f43](https://github.com/linz/topographic-system/commit/3fc5f4304a6a729aee39d4f3246bdd7fbead3b34))
* lower cache control times for mutable stac assets ([#330](https://github.com/linz/topographic-system/issues/330)) ([2e8c7fa](https://github.com/linz/topographic-system/commit/2e8c7fac38d3f0848c64d33ccc6bfd2cc7eff1e8))
* update `chunkd` to support multipart write to s3 from stream BM-1621 ([#115](https://github.com/linz/topographic-system/issues/115)) ([b89c9f7](https://github.com/linz/topographic-system/commit/b89c9f71dedaaa224387b4f9078978fda87c269e))


### Dependencies

* The following workspace dependencies were updated
  * dependencies
    * @linzjs/topographic-system-shared bumped from ^0.8.0 to ^0.9.0
