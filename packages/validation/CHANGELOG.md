# Changelog

## [0.4.0](https://github.com/linz/topographic-system/compare/topographic-system-validation-v0.3.0...topographic-system-validation-v0.4.0) (2026-12-11)


### Features

* BM1747 updated validation config due to schema changes ([#214](https://github.com/linz/topographic-system/issues/214)) ([3dc64fa](https://github.com/linz/topographic-system/commit/3dc64fad72aa50f0034c07bbd92f01abf294df3b))
* **kart-import:** geographic name replace desc_code with full-text as type. BM-1909 ([#453](https://github.com/linz/topographic-system/issues/453)) ([4951c78](https://github.com/linz/topographic-system/commit/4951c785d020a197cf14ba64ea9d0930dd4cf134))
* **kart-import:** Schema updates batch A.  ([#447](https://github.com/linz/topographic-system/issues/447)) ([7f80eda](https://github.com/linz/topographic-system/commit/7f80edac065252af9c503ccde71d7c3a9bd9fffb))
* **kart-import:** Schema Updates Batch B ([#451](https://github.com/linz/topographic-system/issues/451)) ([3f73041](https://github.com/linz/topographic-system/commit/3f730415c81d42fa269a5d3e10f05ec8140eb103))
* store versioned schemas in s3 ([#454](https://github.com/linz/topographic-system/issues/454)) ([8503edd](https://github.com/linz/topographic-system/commit/8503eddb5d5a2a53ff2166b59ac062198e2a222b))
* test case for `feature_not_contains_layers` BM-1596 ([#111](https://github.com/linz/topographic-system/issues/111)) ([eb99930](https://github.com/linz/topographic-system/commit/eb999305fef4bcd11e3302a5e741756e5b5d68d5))
* test cases for `line_not_touches_feature_layers` BM-1595 ([#110](https://github.com/linz/topographic-system/issues/110)) ([5af890b](https://github.com/linz/topographic-system/commit/5af890b8df49be42537a14def845e8e9207e0da9))
* test data for `line_not_on_feature_layers` BM-1594 ([#107](https://github.com/linz/topographic-system/issues/107)) ([d839a2c](https://github.com/linz/topographic-system/commit/d839a2c0d1db883560b3346172d388e5d17ddb26))
* topology validation config BM-1836 ([#331](https://github.com/linz/topographic-system/issues/331)) ([a8e31a9](https://github.com/linz/topographic-system/commit/a8e31a9ef4142b617e0b3accd736c5650ba0afca))
* update schema 0.2 BM-1743 ([#209](https://github.com/linz/topographic-system/issues/209)) ([c7c1775](https://github.com/linz/topographic-system/commit/c7c1775d65e7c4615b34747761dd6b9e840e10a9))


### Bug Fixes

* added layername to null setup BM-1774 ([#223](https://github.com/linz/topographic-system/issues/223)) ([f050203](https://github.com/linz/topographic-system/commit/f05020317f401130937a05eefe2715e08ef4fb8e))
* ignore subfolders when clearing output dir ([#348](https://github.com/linz/topographic-system/issues/348)) ([2a4d552](https://github.com/linz/topographic-system/commit/2a4d552da64e631fbfbb076fdcfc8ca75524d1c3))
* updated to manage date format BM-1853 ([#358](https://github.com/linz/topographic-system/issues/358)) ([21c593f](https://github.com/linz/topographic-system/commit/21c593faaba9afe2d0ef7602eac6b1b83c118934))
* validation check dependencies BM-1748 ([#217](https://github.com/linz/topographic-system/issues/217)) ([2e68176](https://github.com/linz/topographic-system/commit/2e6817689d242b5bf3d2b2f90330fdb77b32e5f3))
* waterfall was still in water_point - removed ([#498](https://github.com/linz/topographic-system/issues/498)) ([a46c234](https://github.com/linz/topographic-system/commit/a46c23486a06ae28787da5ce1cc125cfa4ec397f))

## [0.3.0](https://github.com/linz/topographic-system/compare/topographic-system-validation-v0.2.0...topographic-system-validation-v0.3.0) (2026-04-01)


### Features

* add initial test data for `feature_not_on_layers` and `feature_in_layers` BM-1592 ([#102](https://github.com/linz/topographic-system/issues/102)) ([73f2219](https://github.com/linz/topographic-system/commit/73f2219686daf263a91258f379b76b6d557f2d21))

## [0.2.0](https://github.com/linz/topographic-system/compare/topographic-system-validation-v0.1.0...topographic-system-validation-v0.2.0) (2026-03-10)


### Features

* python package to validate topographic data BM-1518 ([#44](https://github.com/linz/topographic-system/issues/44)) ([908e2cb](https://github.com/linz/topographic-system/commit/908e2cb7647e651fa4f17f42f1c6b41b088d911d))

## 0.1.0 (2026-03-02)


### Features

* python package to validate topographic data BM-1518 ([#44](https://github.com/linz/topographic-system/issues/44)) ([908e2cb](https://github.com/linz/topographic-system/commit/908e2cb7647e651fa4f17f42f1c6b41b088d911d))
