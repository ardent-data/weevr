# Changelog

## [2.0.0-alpha.6](https://github.com/ardent-data/weevr/compare/weevr-v2.0.0-alpha.5...weevr-v2.0.0-alpha.6) (2027-01-01)


### ⚠ BREAKING CHANGES

* **operations:** limit overwrites and deletes to a declared scope ([#401](https://github.com/ardent-data/weevr/issues/401))

### Features

* **operations:** limit overwrites and deletes to a declared scope ([#401](https://github.com/ardent-data/weevr/issues/401)) ([248f804](https://github.com/ardent-data/weevr/commit/248f804fa7d8e7f93a98b2f5d87412ab4ce79e95))


### Bug Fixes

* **operations:** keep wide merges on Fabric's native engine ([#399](https://github.com/ardent-data/weevr/issues/399)) ([7be0ba8](https://github.com/ardent-data/weevr/commit/7be0ba86763b2cd79e7124b1916ee9afa764a030))

## [2.0.0-alpha.5](https://github.com/ardent-data/weevr/compare/weevr-v2.0.0-alpha.4...weevr-v2.0.0-alpha.5) (2026-12-31)


### ⚠ BREAKING CHANGES

* **operations:** update merged rows only when they change ([#396](https://github.com/ardent-data/weevr/issues/396))
* **operations:** fail loudly on dirty casts in any Spark session ([#392](https://github.com/ardent-data/weevr/issues/392))
* **engine:** compute keys from the target's column types ([#391](https://github.com/ardent-data/weevr/issues/391))
* **config:** reject quarantine rules on merges that delete rows ([#389](https://github.com/ardent-data/weevr/issues/389))
* **engine:** keep every run's quarantined rows in the run store ([#387](https://github.com/ardent-data/weevr/issues/387))
* **config:** reject unknown target keys and fix dimension merges ([#384](https://github.com/ardent-data/weevr/issues/384))
* **model:** replace schema_drift with drift settings per kind ([#383](https://github.com/ardent-data/weevr/issues/383))
* **engine:** reject null merge keys and unused merge settings ([#382](https://github.com/ardent-data/weevr/issues/382))
* **model:** use one vocabulary for config options and keys ([#381](https://github.com/ardent-data/weevr/issues/381))
* **model:** type quality gates per check and add severity ([#379](https://github.com/ardent-data/weevr/issues/379))
* **model:** add key strategies and a collision-free hash encoding ([#377](https://github.com/ardent-data/weevr/issues/377))

### Features

* **config:** reject unknown target keys and fix dimension merges ([#384](https://github.com/ardent-data/weevr/issues/384)) ([504d0e1](https://github.com/ardent-data/weevr/commit/504d0e1885ed20a8fdc90c09a24680f90a61194e))
* **engine:** keep every run's quarantined rows in the run store ([#387](https://github.com/ardent-data/weevr/issues/387)) ([4e23713](https://github.com/ardent-data/weevr/commit/4e2371322b04e97ab5c72377d4c713e7529e2c22))
* **engine:** reject null merge keys and unused merge settings ([#382](https://github.com/ardent-data/weevr/issues/382)) ([fd5aa4d](https://github.com/ardent-data/weevr/commit/fd5aa4def1ab5b04c3c8269b22636c3631cb19a4))
* **engine:** widen column types when drift allows it ([#386](https://github.com/ardent-data/weevr/issues/386)) ([fd85b55](https://github.com/ardent-data/weevr/commit/fd85b55b906509f921976c149c54db92eeaf8973))
* **model:** add key strategies and a collision-free hash encoding ([#377](https://github.com/ardent-data/weevr/issues/377)) ([04e6a8f](https://github.com/ardent-data/weevr/commit/04e6a8fb0925d88e636c45f9d23d6e7cba133bc8))
* **model:** declare table storage settings on targets ([#385](https://github.com/ardent-data/weevr/issues/385)) ([0e50aa2](https://github.com/ardent-data/weevr/commit/0e50aa2bd42a3f54e0ab9dcbc1f87ffea630afb9))
* **model:** replace schema_drift with drift settings per kind ([#383](https://github.com/ardent-data/weevr/issues/383)) ([58731eb](https://github.com/ardent-data/weevr/commit/58731eb5be89aa53088f3adef22bcf645d19d1b8))
* **model:** type quality gates per check and add severity ([#379](https://github.com/ardent-data/weevr/issues/379)) ([d6306f6](https://github.com/ardent-data/weevr/commit/d6306f6f2ddba4033427e1a322762a7caa0428cc))
* **model:** use one vocabulary for config options and keys ([#381](https://github.com/ardent-data/weevr/issues/381)) ([8b1e420](https://github.com/ardent-data/weevr/commit/8b1e42082ad33a413704e26f1cd2a8573808c6df))
* **operations:** add flatten, explode and variant_extract steps ([#394](https://github.com/ardent-data/weevr/issues/394)) ([a17fa38](https://github.com/ardent-data/weevr/commit/a17fa3836ecce44a55961ae63e6381d1eb161dd2))
* **operations:** fail loudly on dirty casts in any Spark session ([#392](https://github.com/ardent-data/weevr/issues/392)) ([3888185](https://github.com/ardent-data/weevr/commit/38881858ee214d3c27d045809e656bcc87c53076))
* **operations:** update merged rows only when they change ([#396](https://github.com/ardent-data/weevr/issues/396)) ([cabe3d1](https://github.com/ardent-data/weevr/commit/cabe3d156f36f06a6be75a944e59866dfa2b173e))
* **telemetry:** keep every check result in the run store ([#380](https://github.com/ardent-data/weevr/issues/380)) ([7b8fd98](https://github.com/ardent-data/weevr/commit/7b8fd987bbf904d971698b69d3a5eb1fc5aac099))


### Bug Fixes

* **config:** locate connection and telemetry-setting diagnostics ([#393](https://github.com/ardent-data/weevr/issues/393)) ([4808a64](https://github.com/ardent-data/weevr/commit/4808a64693908fc6c3b3e74abd0d585fbe262cd9))
* **config:** reject quarantine rules on merges that delete rows ([#389](https://github.com/ardent-data/weevr/issues/389)) ([9808cef](https://github.com/ardent-data/weevr/commit/9808cefea887ed3b6cd0409061d939e33c40879c))
* **engine:** compute keys from the target's column types ([#391](https://github.com/ardent-data/weevr/issues/391)) ([ad3defc](https://github.com/ardent-data/weevr/commit/ad3defc85bc75767f8525cc52cc10f397d48183f))
* **engine:** correct variant messages and false added-column reports ([#395](https://github.com/ardent-data/weevr/issues/395)) ([2a71cd1](https://github.com/ardent-data/weevr/commit/2a71cd1d23b513983a98303f371e0f1d0cf496ec))

## [2.0.0-alpha.4](https://github.com/ardent-data/weevr/compare/weevr-v2.0.0-alpha.3...weevr-v2.0.0-alpha.4) (2026-12-21)


### ⚠ BREAKING CHANGES

* **telemetry:** stream runs through sinks with a telemetry block ([#364](https://github.com/ardent-data/weevr/issues/364))
* **telemetry:** replace the telemetry trees with one typed run tree ([#362](https://github.com/ardent-data/weevr/issues/362))
* **config:** resolve connections through a scoped registry ([#361](https://github.com/ardent-data/weevr/issues/361))
* **config:** load projects from any config source ([#336](https://github.com/ardent-data/weevr/issues/336))

### Features

* **config:** load projects from any config source ([#336](https://github.com/ardent-data/weevr/issues/336)) ([bfcb104](https://github.com/ardent-data/weevr/commit/bfcb1043c5757b7e8c318b20d85d04ea6df460ab))
* **config:** resolve connections through a scoped registry ([#361](https://github.com/ardent-data/weevr/issues/361)) ([dfede73](https://github.com/ardent-data/weevr/commit/dfede73197666c245b6b0aae4841b522c9b22cc1))
* **telemetry:** add eventhouse and otlp telemetry sinks ([#365](https://github.com/ardent-data/weevr/issues/365)) ([7eaac12](https://github.com/ardent-data/weevr/commit/7eaac124138f91cd057e7be4fe7905718a129fab))
* **telemetry:** replace the telemetry trees with one typed run tree ([#362](https://github.com/ardent-data/weevr/issues/362)) ([3771f85](https://github.com/ardent-data/weevr/commit/3771f853886e05bb7a391573600df7fe0d83c905))
* **telemetry:** stream runs through sinks with a telemetry block ([#364](https://github.com/ardent-data/weevr/issues/364)) ([0d3b298](https://github.com/ardent-data/weevr/commit/0d3b298416d2d702e7c8540bd0e91fda693e1dde))


### Bug Fixes

* **config:** name the declaring file for errors in inherited defaults ([#374](https://github.com/ardent-data/weevr/issues/374)) ([77f777e](https://github.com/ardent-data/weevr/commit/77f777e723de132e9e90eeb40c42c71f864fc1b2))
* **config:** reject merge deletes on threads that don't load in full ([#343](https://github.com/ardent-data/weevr/issues/343)) ([33ab126](https://github.com/ardent-data/weevr/commit/33ab1263ca2e7b28faec500dc7019d9b230cbd12))
* **engine:** treat condition params as values, not expression text ([#357](https://github.com/ardent-data/weevr/issues/357)) ([8a6651f](https://github.com/ardent-data/weevr/commit/8a6651f119e061bad8d9de532c21b5a50a268b32))
* **operations:** fail merge batches with duplicate or null match keys ([#353](https://github.com/ardent-data/weevr/issues/353)) ([4dfbad2](https://github.com/ardent-data/weevr/commit/4dfbad28079a0ff284b963279f43431c7dd48b5f))
* **operations:** fail or warn when a validation rule can't be evaluated ([#360](https://github.com/ardent-data/weevr/issues/360)) ([617f785](https://github.com/ardent-data/weevr/commit/617f785cc0ab6d6565fee00f3d59faa38b2a15b9))
* **operations:** keep one current SCD2 row per business key ([#345](https://github.com/ardent-data/weevr/issues/345)) ([5a3b145](https://github.com/ardent-data/weevr/commit/5a3b145f55e7a6b7489ab091caa052ae63b9407a))
* **operations:** pin incremental and CDC reads to one source snapshot ([#350](https://github.com/ardent-data/weevr/issues/350)) ([da4b2ef](https://github.com/ardent-data/weevr/commit/da4b2efb6c29493bc2820f24afbbc93a28de3b4b))
* **operations:** replace CDC rows on a delete followed by an insert ([#341](https://github.com/ardent-data/weevr/issues/341)) ([c125ea2](https://github.com/ardent-data/weevr/commit/c125ea2c56b537fb4e070aec650d68de95114862))
* **operations:** restore soft-deleted rows when a CDC change brings the key back ([#355](https://github.com/ardent-data/weevr/issues/355)) ([6b188a4](https://github.com/ardent-data/weevr/commit/6b188a4edea24b8f0372e942af58d4a14676a3aa))

## [2.0.0-alpha.3](https://github.com/ardent-data/weevr/compare/weevr-v2.0.0-alpha.2...weevr-v2.0.0-alpha.3) (2026-11-28)


### ⚠ BREAKING CHANGES

* **config:** declare project scope in weevr.yaml ([#335](https://github.com/ardent-data/weevr/issues/335))
* **config:** bind params per scope and remove bare references ([#333](https://github.com/ardent-data/weevr/issues/333))
* **config:** v2 document envelope, project root and run store layout ([#332](https://github.com/ardent-data/weevr/issues/332))
* **config:** report config problems as coded diagnostics ([#318](https://github.com/ardent-data/weevr/issues/318))

### Features

* **config:** bind params per scope and remove bare references ([#333](https://github.com/ardent-data/weevr/issues/333)) ([855193b](https://github.com/ardent-data/weevr/commit/855193b184b37e9e853a46b329e1eaa3220a8f9e))
* **config:** declare project scope in weevr.yaml ([#335](https://github.com/ardent-data/weevr/issues/335)) ([8d3dd31](https://github.com/ardent-data/weevr/commit/8d3dd3101e8dfc494cc9493741469b1e8d102eff))
* **config:** load configs into a typed document tree ([#316](https://github.com/ardent-data/weevr/issues/316)) ([59de288](https://github.com/ardent-data/weevr/commit/59de288d528a2e443785865497d587b0e5895990))
* **config:** report config problems as coded diagnostics ([#318](https://github.com/ardent-data/weevr/issues/318)) ([2e0cff9](https://github.com/ardent-data/weevr/commit/2e0cff9d86f39895a0ecbfc50b2ee1362ca0921a))
* **config:** v2 document envelope, project root and run store layout ([#332](https://github.com/ardent-data/weevr/issues/332)) ([2d8f8e0](https://github.com/ardent-data/weevr/commit/2d8f8e04aa3af589993ccf586a8dff1a2eefc844))


### Bug Fixes

* **config:** honor enabled false on every export ([#321](https://github.com/ardent-data/weevr/issues/321)) ([8f0b341](https://github.com/ardent-data/weevr/commit/8f0b341d4f6e56bbdf59df17061b935f93266f62))
* **engine:** read YAML column sets from their file ([#326](https://github.com/ardent-data/weevr/issues/326)) ([3e3cf0b](https://github.com/ardent-data/weevr/commit/3e3cf0be919b160bd4414967abd015502b975d0a))
* **model:** reject unsupported source types at load ([#328](https://github.com/ardent-data/weevr/issues/328)) ([41c7082](https://github.com/ardent-data/weevr/commit/41c70824704b29b91210f559f9d30efea71cff00))
* **operations:** insert CDC updates for keys missing from the target ([#324](https://github.com/ardent-data/weevr/issues/324)) ([bcf2e98](https://github.com/ardent-data/weevr/commit/bcf2e98d04b1ca68aa8fa804ff2b74a651f66b71))

## [2.0.0-alpha.2](https://github.com/ardent-data/weevr/compare/weevr-v2.0.0-alpha.1...weevr-v2.0.0-alpha.2) (2026-11-15)


### ⚠ BREAKING CHANGES

* **build:** raise Python floors and retire the Runtime 1.3 stack ([#312](https://github.com/ardent-data/weevr/issues/312))

### Bug Fixes

* **config:** join relative lookup source paths to the project root ([#315](https://github.com/ardent-data/weevr/issues/315)) ([aff4a42](https://github.com/ardent-data/weevr/commit/aff4a42f57ac137bed27904c956a776bf768e56c))
* **config:** reject rename steps that name an undefined column set ([#309](https://github.com/ardent-data/weevr/issues/309)) ([da24899](https://github.com/ardent-data/weevr/commit/da24899a5e112dc9c4ba4b0411d573f63f3a4ebf))
* **engine:** mark v2 prereleases as Alpha and break an import cycle ([#297](https://github.com/ardent-data/weevr/issues/297)) ([1f663f3](https://github.com/ardent-data/weevr/commit/1f663f30e63498d5ad937e3fb3fe189b0f5b8c4e))
* **engine:** measure row_count_delta gates against the pre-run count ([#301](https://github.com/ardent-data/weevr/issues/301)) ([ee61798](https://github.com/ardent-data/weevr/commit/ee6179879076f4b718e1db2985db9df2e68c7bd9))
* **engine:** stop validate and preview failing on in-run sources ([#307](https://github.com/ardent-data/weevr/issues/307)) ([6d41732](https://github.com/ardent-data/weevr/commit/6d41732f549c95cdd135aa8e817c13346a18fe39))
* **operations:** apply SCD2 overwrite columns in place across all versions ([#304](https://github.com/ardent-data/weevr/issues/304)) ([f4c98cf](https://github.com/ardent-data/weevr/commit/f4c98cfa983e9110bd600219e63dc9a79e7e13c3))


### Miscellaneous Chores

* **build:** raise Python floors and retire the Runtime 1.3 stack ([#312](https://github.com/ardent-data/weevr/issues/312)) ([94e2501](https://github.com/ardent-data/weevr/commit/94e2501dc35f4ce837dac72dfc13bb04268b1d9c))

## [2.0.0-alpha.1](https://github.com/ardent-data/weevr/compare/weevr-v1.21.0...weevr-v2.0.0-alpha.1) (2026-11-09)


### ⚠ BREAKING CHANGES

* **engine:** removed back-compat import paths. weevr.config.duration -> weevr.duration; weevr.operations.reserved_words -> weevr.reserved_words; audit-template names are no longer exported from weevr.operations.audit or weevr.operations -> import them from weevr.config.audit_templates.

### Code Refactoring

* **engine:** drop back-compat import shims, lock core layering ([#296](https://github.com/ardent-data/weevr/issues/296)) ([f9c2c47](https://github.com/ardent-data/weevr/commit/f9c2c47e2f467d92d1b4f7acf96baf13e5137712))


### Continuous Integration

* **build:** release v2 prereleases from main ([#294](https://github.com/ardent-data/weevr/issues/294)) ([b746df8](https://github.com/ardent-data/weevr/commit/b746df8e52c6ac0d18a92e45a597f5869b951cac))

## [1.21.0](https://github.com/ardent-data/weevr/compare/weevr-v1.20.7...weevr-v1.21.0) (2026-11-04)


### Features

* **build:** support Fabric Runtime 2.0 alongside Runtime 1.3 ([#282](https://github.com/ardent-data/weevr/issues/282)) ([9451644](https://github.com/ardent-data/weevr/commit/9451644617133ec9a1b1874b822fb089155e016e))

## [1.20.7](https://github.com/ardent-data/weevr/compare/weevr-v1.20.6...weevr-v1.20.7) (2026-11-03)


### Bug Fixes

* **operations:** keep dimension merge counts under auto compaction ([#279](https://github.com/ardent-data/weevr/issues/279)) ([df3722a](https://github.com/ardent-data/weevr/commit/df3722a623db79bc0742271f5f33f2768a06c1e5))

## [1.20.6](https://github.com/ardent-data/weevr/compare/weevr-v1.20.5...weevr-v1.20.6) (2026-11-01)


### Bug Fixes

* **engine:** run with blocks in preview and drop case-variant columns ([#275](https://github.com/ardent-data/weevr/issues/275)) ([0e2b207](https://github.com/ardent-data/weevr/commit/0e2b2077cd2e09ffb4bfce07571f150fa830efcb))

## [1.20.5](https://github.com/ardent-data/weevr/compare/weevr-v1.20.4...weevr-v1.20.5) (2026-11-01)


### Bug Fixes

* **state:** stop parallel threads failing on a new watermark table ([#273](https://github.com/ardent-data/weevr/issues/273)) ([373ef90](https://github.com/ardent-data/weevr/commit/373ef905a2e005ce2e856fa8dc77ee26e5ed2f1b))

## [1.20.4](https://github.com/ardent-data/weevr/compare/weevr-v1.20.3...weevr-v1.20.4) (2026-11-01)


### Bug Fixes

* **config:** close CDC, preview, and validation correctness gaps ([#271](https://github.com/ardent-data/weevr/issues/271)) ([4053ec7](https://github.com/ardent-data/weevr/commit/4053ec7a245609b510b1744cb376efaa5ab6a3be))
* **engine:** make schema drift and warp lookup work as documented ([#269](https://github.com/ardent-data/weevr/issues/269)) ([9ed3347](https://github.com/ardent-data/weevr/commit/9ed334737ffae405164578c6ee715780f5189cdc))
* **operations:** keep names, digits, and types intact in transforms ([#267](https://github.com/ardent-data/weevr/issues/267)) ([4c64ee8](https://github.com/ardent-data/weevr/commit/4c64ee86a5dd61b1a843069ed6be6c37eb9f610b))
* **state:** stop watermark state losing or duplicating rows ([#270](https://github.com/ardent-data/weevr/issues/270)) ([86497d1](https://github.com/ardent-data/weevr/commit/86497d12d630664c0375978c4528db008e86d824))

## [1.20.3](https://github.com/ardent-data/weevr/compare/weevr-v1.20.2...weevr-v1.20.3) (2026-10-26)


### Bug Fixes

* **model:** accept the flat audit_templates shorthand ([#263](https://github.com/ardent-data/weevr/issues/263)) ([6d4930c](https://github.com/ardent-data/weevr/commit/6d4930c2d62eb37ae4f202dc1c3eb3363c9a8599))

## [1.20.2](https://github.com/ardent-data/weevr/compare/weevr-v1.20.1...weevr-v1.20.2) (2026-10-26)


### Bug Fixes

* **config:** defer thread, weave, and loom variables to execution ([#259](https://github.com/ardent-data/weevr/issues/259)) ([e531e98](https://github.com/ardent-data/weevr/commit/e531e9800ae954f491ea69607835a538a5b21903))
* **engine:** report the real weave name outside loom runs ([#261](https://github.com/ardent-data/weevr/issues/261)) ([6733bad](https://github.com/ardent-data/weevr/commit/6733badddc60f2f73a376286eeb6b59fdc2c5e61))

## [1.20.1](https://github.com/ardent-data/weevr/compare/weevr-v1.20.0...weevr-v1.20.1) (2026-10-24)


### Bug Fixes

* **config:** enforce dimension and resolve lookup rules at load ([#255](https://github.com/ardent-data/weevr/issues/255)) ([7fb8908](https://github.com/ardent-data/weevr/commit/7fb89083247f8d5df62145a81546c1785d98e95c))
* **config:** reject duplicate weave names in a loom ([#252](https://github.com/ardent-data/weevr/issues/252)) ([a62e6b2](https://github.com/ardent-data/weevr/commit/a62e6b2f2c48a9f54cf2c3a2037b5b426ccaa7a1))
* **config:** skip unrelated src dirs in the partial-install warning ([#256](https://github.com/ardent-data/weevr/issues/256)) ([60744a9](https://github.com/ardent-data/weevr/commit/60744a9da33aad064e33364a3a18fef08ef76be8))
* **engine:** resolve lookups by name at thread, weave, and loom level ([#254](https://github.com/ardent-data/weevr/issues/254)) ([97393cd](https://github.com/ardent-data/weevr/commit/97393cd6f9ad1bba5f3ce4937279bf88ddd3e1e1))

## [1.20.0](https://github.com/ardent-data/weevr/compare/weevr-v1.19.3...weevr-v1.20.0) (2026-10-23)


### Features

* **config:** add load_resolved for Spark-free resolved children ([#245](https://github.com/ardent-data/weevr/issues/245)) ([6db4263](https://github.com/ardent-data/weevr/commit/6db4263e1a92a9671930ba702ead38a09e6ee954))

## [1.19.3](https://github.com/ardent-data/weevr/compare/weevr-v1.19.2...weevr-v1.19.3) (2026-10-23)


### Bug Fixes

* **config:** resolve inline weaves defined in a loom ([#243](https://github.com/ardent-data/weevr/issues/243)) ([209803f](https://github.com/ardent-data/weevr/commit/209803f1cb14e9cce7a80dc91154a3999400d6a1))

## [1.19.2](https://github.com/ardent-data/weevr/compare/weevr-v1.19.1...weevr-v1.19.2) (2026-10-23)


### Bug Fixes

* **model:** require watermark_type for incremental_watermark loads ([#240](https://github.com/ardent-data/weevr/issues/240)) ([e8117b3](https://github.com/ardent-data/weevr/commit/e8117b30b94a93bd510ce9bd02517542c80c0211))

## [1.19.1](https://github.com/ardent-data/weevr/compare/weevr-v1.19.0...weevr-v1.19.1) (2026-10-22)


### Bug Fixes

* **config:** identify the source file on every config load error ([#235](https://github.com/ardent-data/weevr/issues/235)) ([9d64eba](https://github.com/ardent-data/weevr/commit/9d64eba2d7319803aa1bf3791141be6abc17de16))
* **config:** validate referenced threads and expand foreach steps ([#238](https://github.com/ardent-data/weevr/issues/238)) ([2ab27f0](https://github.com/ardent-data/weevr/commit/2ab27f0c3a99bece9c64548ab7dfd6b8fc03680e))

## [1.19.0](https://github.com/ardent-data/weevr/compare/weevr-v1.18.1...weevr-v1.19.0) (2026-07-21)


### Features

* **engine:** collect pipeline step statistics lazily via observations ([#204](https://github.com/ardent-data/weevr/issues/204)) ([780468c](https://github.com/ardent-data/weevr/commit/780468c6b8ab0192841f2556d623d5388b8ef039))
* **engine:** execute each thread's DAG once behind a materialization boundary ([#205](https://github.com/ardent-data/weevr/issues/205)) ([8cf8122](https://github.com/ardent-data/weevr/commit/8cf81229e6f6da24355d1d6426907d530e0b6925))
* **engine:** wire execution block with max_parallel_threads ([#191](https://github.com/ardent-data/weevr/issues/191)) ([4cef89d](https://github.com/ardent-data/weevr/commit/4cef89ddae9d1b08006177933bde1fa868403de1))


### Bug Fixes

* **config:** guard incremental_watermark against overwrite writes ([#193](https://github.com/ardent-data/weevr/issues/193)) ([1956594](https://github.com/ardent-data/weevr/commit/19565943b788ac0e273c998080cc9bd11b0facf7))
* **engine:** allow condition-gated writers to share a target safely ([#212](https://github.com/ardent-data/weevr/issues/212)) ([431d390](https://github.com/ardent-data/weevr/commit/431d39058bc986436f70813733a1e0e03d5fec1d))
* **engine:** harden write existence probes and commit attribution ([#211](https://github.com/ardent-data/weevr/issues/211)) ([b09aa1a](https://github.com/ardent-data/weevr/commit/b09aa1aec67bf48506e58f9115d9d44a697205c0))
* **engine:** keep loom-level lookup caches alive across weaves ([#188](https://github.com/ardent-data/weevr/issues/188)) ([4e6390d](https://github.com/ardent-data/weevr/commit/4e6390d1364967367e248973d418cb6c57d9412f))
* **engine:** reject unordered same-target threads at plan time ([#192](https://github.com/ardent-data/weevr/issues/192)) ([87b8207](https://github.com/ardent-data/weevr/commit/87b820773a24c735f031edca9d5a128e21c1890b))
* **operations:** apply on_no_match_source delete and soft_delete clauses ([#203](https://github.com/ardent-data/weevr/issues/203)) ([57ce51e](https://github.com/ardent-data/weevr/commit/57ce51ec9cf74cd38de3e7f492ef23efc5cd1fa3))
* **operations:** merge CDC change windows to latest state per key ([#194](https://github.com/ardent-data/weevr/issues/194)) ([29750d4](https://github.com/ardent-data/weevr/commit/29750d4213d4cd35637376bb46ead1d3235032a6))
* **operations:** scope versioned dimension merge to current rows ([#195](https://github.com/ardent-data/weevr/issues/195)) ([7e87d1a](https://github.com/ardent-data/weevr/commit/7e87d1a689eb84c118562a45d25f587d39bc79cd))
* **operations:** single-pass fact and warp validation probes ([#190](https://github.com/ardent-data/weevr/issues/190)) ([590c559](https://github.com/ardent-data/weevr/commit/590c55976603ac93fbf50f890d0e14cdeac18e33))

## [1.18.1](https://github.com/ardent-data/weevr/compare/weevr-v1.18.0...weevr-v1.18.1) (2026-05-27)


### Bug Fixes

* **model:** support ReservedWordConfig rename in core-only installs ([#174](https://github.com/ardent-data/weevr/issues/174)) ([4e178b0](https://github.com/ardent-data/weevr/commit/4e178b0c526ad9e723d613e1222a42ae120f5315))

## [1.18.0](https://github.com/ardent-data/weevr/compare/weevr-v1.17.0...weevr-v1.18.0) (2026-05-07)


### Features

* split into weevr-core and weevr workspace wheels ([#169](https://github.com/ardent-data/weevr/issues/169)) ([d2485e0](https://github.com/ardent-data/weevr/commit/d2485e03694170b0e7f5acfbb030d7ebc7ba8115))

## [1.17.0](https://github.com/ardent-data/weevr/compare/weevr-v1.16.4...weevr-v1.17.0) (2026-05-01)


### Features

* enable Spark-free imports for the validation API ([#167](https://github.com/ardent-data/weevr/issues/167)) ([3da6bf7](https://github.com/ardent-data/weevr/commit/3da6bf7a9f24571ee7b6320b952a4b848c79bf20))

## [1.16.4](https://github.com/ardent-data/weevr/compare/weevr-v1.16.3...weevr-v1.16.4) (2026-04-21)


### Bug Fixes

* **config:** wire loom-level declared params to ${param.x} namespace ([#159](https://github.com/ardent-data/weevr/issues/159)) ([59982b0](https://github.com/ardent-data/weevr/commit/59982b08e264b496dcfd52685094d4ba029debbf))
* **operations:** respect business-key column type in seed_system_members ([#162](https://github.com/ardent-data/weevr/issues/162)) ([c68e8c3](https://github.com/ardent-data/weevr/commit/c68e8c33eeae85d0826ccf1b815a4399753a8116))
* **operations:** support Date/Timestamp/Decimal in fill_null type_defaults ([#161](https://github.com/ardent-data/weevr/issues/161)) ([165bc12](https://github.com/ardent-data/weevr/commit/165bc128f5d9fd2a165b616782f03d22bc7e8e71))

## [1.16.3](https://github.com/ardent-data/weevr/compare/weevr-v1.16.2...weevr-v1.16.3) (2026-04-11)


### Bug Fixes

* **engine:** propagate connections to lookup materialization and fix join dup-key-drop ([#151](https://github.com/ardent-data/weevr/issues/151)) ([8cd99e7](https://github.com/ardent-data/weevr/commit/8cd99e74c17bb5fd5be84a5a82d16faccb76af84))

## [1.16.2](https://github.com/ardent-data/weevr/compare/weevr-v1.16.1...weevr-v1.16.2) (2026-04-08)


### Bug Fixes

* **engine:** support connection-backed delta column sets ([#146](https://github.com/ardent-data/weevr/issues/146)) ([8c53327](https://github.com/ardent-data/weevr/commit/8c53327b7329555a95281701ceb68b7d3b1a4089))

## [1.16.1](https://github.com/ardent-data/weevr/compare/weevr-v1.16.0...weevr-v1.16.1) (2026-04-08)


### Bug Fixes

* **config:** load OneLake configs via Hadoop FS abstraction ([#142](https://github.com/ardent-data/weevr/issues/142)) ([a2c7621](https://github.com/ardent-data/weevr/commit/a2c7621e21f74bceaaa6380971ce682eb48c50ed))

## [1.16.0](https://github.com/ardent-data/weevr/compare/weevr-v1.15.0...weevr-v1.16.0) (2026-04-07)


### Features

* **engine:** parse string-typed watermark columns with watermark_format ([#139](https://github.com/ardent-data/weevr/issues/139)) ([a17eb98](https://github.com/ardent-data/weevr/commit/a17eb985ba26cc7f5180ba5ffe016792bb6d377d))

## [1.15.0](https://github.com/ardent-data/weevr/compare/weevr-v1.14.0...weevr-v1.15.0) (2026-04-07)


### Features

* **engine:** compose watermark_column with generic cdc reads ([#136](https://github.com/ardent-data/weevr/issues/136)) ([0d3469d](https://github.com/ardent-data/weevr/commit/0d3469d82dc34908ea3a8aebcb05b291e012f3e5))

## [1.14.0](https://github.com/ardent-data/weevr/compare/weevr-v1.13.0...weevr-v1.14.0) (2026-04-07)


### Features

* **engine:** add suffix, rename, revert, and drop reserved word strategies ([#133](https://github.com/ardent-data/weevr/issues/133)) ([505159d](https://github.com/ardent-data/weevr/commit/505159d466605cee19574e74de2084431d377051))

## [1.13.0](https://github.com/ardent-data/weevr/compare/weevr-v1.12.0...weevr-v1.13.0) (2026-04-04)


### Features

* **engine:** add thread parameterization and instance aliasing ([#130](https://github.com/ardent-data/weevr/issues/130)) ([404e9eb](https://github.com/ardent-data/weevr/commit/404e9ebea1c7b451108f71e3f1a9ebeb88f9dcbb))

## [1.12.0](https://github.com/ardent-data/weevr/compare/weevr-v1.11.1...weevr-v1.12.0) (2026-04-03)


### Features

* add `soft_delete_active_value` for retained rows in merge ([#125](https://github.com/ardent-data/weevr/issues/125)) ([f7e8000](https://github.com/ardent-data/weevr/commit/f7e80005deeb0b52c446346387fadca22f641a8a))

## [1.11.1](https://github.com/ardent-data/weevr/compare/weevr-v1.11.0...weevr-v1.11.1) (2026-04-02)


### Bug Fixes

* **engine:** render summary and explain without escaped newlines in REPLs ([#123](https://github.com/ardent-data/weevr/issues/123)) ([655ce42](https://github.com/ardent-data/weevr/commit/655ce42553d43b7f6c495e4ae696bb70012712a6))

## [1.11.0](https://github.com/ardent-data/weevr/compare/weevr-v1.10.0...weevr-v1.11.0) (2026-04-02)


### Features

* **config:** add connection abstraction and fabric context variables ([#115](https://github.com/ardent-data/weevr/issues/115)) ([b8b1cfe](https://github.com/ardent-data/weevr/commit/b8b1cfe1e24b883c77f46f763dc8bd9477f731ec))
* **engine:** add date_sequence and int_sequence generated source types ([#119](https://github.com/ardent-data/weevr/issues/119)) ([cd191c4](https://github.com/ardent-data/weevr/commit/cd191c454277677f14b9277ab5d3c7d0ca982a74))
* **engine:** add warp schema contracts and schema drift handling ([#120](https://github.com/ardent-data/weevr/issues/120)) ([0216379](https://github.com/ardent-data/weevr/commit/02163793b8cb58dec62b47c534fa13284aa7a50c))
* **engine:** add with block for named sub-pipelines ([#118](https://github.com/ardent-data/weevr/issues/118)) ([dc1447f](https://github.com/ardent-data/weevr/commit/dc1447f3236f93894a23970985b1c422039bc8fe))


### Bug Fixes

* **engine:** address pre-release review findings ([#121](https://github.com/ardent-data/weevr/issues/121)) ([19f57b7](https://github.com/ardent-data/weevr/commit/19f57b72b030e47dd686e3395be5028aa9712de0))

## [1.10.0](https://github.com/ardent-data/weevr/compare/weevr-v1.9.0...weevr-v1.10.0) (2026-03-28)


### Features

* add concat, map, format steps and type-aware fill_null ([#108](https://github.com/ardent-data/weevr/issues/108)) ([fae398c](https://github.com/ardent-data/weevr/commit/fae398c5d645a32e7bb5469b16bbd1b471c63090))
* **engine:** add analytical target modes with dimension and fact blocks ([#109](https://github.com/ardent-data/weevr/issues/109)) ([0046cc2](https://github.com/ardent-data/weevr/commit/0046cc2a972516456982561285aa91b26d27602e))
* **engine:** add audit column templates with built-in presets ([#107](https://github.com/ardent-data/weevr/issues/107)) ([ae729fe](https://github.com/ardent-data/weevr/commit/ae729fe8922cb6bede35f48a2abaf555481b4e18))
* **engine:** add resolve step for FK resolution with batch mode and fk_sentinel_rate assertion ([#110](https://github.com/ardent-data/weevr/issues/110)) ([860ca34](https://github.com/ardent-data/weevr/commit/860ca342a3992f8edb4a130b8962ea21b3bde5d7))
* **engine:** add shared resource universality across loom, weave, and thread levels ([#105](https://github.com/ardent-data/weevr/issues/105)) ([1715b71](https://github.com/ardent-data/weevr/commit/1715b7198581d1aed31958b583baa6ba0af01a30))

## [1.9.0](https://github.com/ardent-data/weevr/compare/weevr-v1.8.0...weevr-v1.9.0) (2026-03-26)


### Features

* **engine:** add reserved word presets for Power BI, DAX, M, and T-SQL ([#101](https://github.com/ardent-data/weevr/issues/101)) ([bd16bf4](https://github.com/ardent-data/weevr/commit/bd16bf4949cb1cfd6014e32022c69cded51f4dc8))

## [1.8.0](https://github.com/ardent-data/weevr/compare/weevr-v1.7.1...weevr-v1.8.0) (2026-03-24)


### Features

* **engine:** add dictionary rename and naming enhancements ([#97](https://github.com/ardent-data/weevr/issues/97)) ([e22bd49](https://github.com/ardent-data/weevr/commit/e22bd49d17ddcdfc2caf3c91ca202762a455ee79))

## [1.7.1](https://github.com/ardent-data/weevr/compare/weevr-v1.7.0...weevr-v1.7.1) (2026-03-15)


### Bug Fixes

* **engine:** rewrite Sankey waterfall with proper visualization ([#93](https://github.com/ardent-data/weevr/issues/93)) ([19317e9](https://github.com/ardent-data/weevr/commit/19317e90cd9a230e872b314a887a311bea947fc9))

## [1.7.0](https://github.com/ardent-data/weevr/compare/weevr-v1.6.0...weevr-v1.7.0) (2026-03-15)


### Features

* **engine:** add export secondary outputs with cascade and format support ([#90](https://github.com/ardent-data/weevr/issues/90)) ([e38addc](https://github.com/ardent-data/weevr/commit/e38addc3874fdd1f8fa7dc725029f3ed6a5b7934))

## [1.6.0](https://github.com/ardent-data/weevr/compare/weevr-v1.5.0...weevr-v1.6.0) (2026-03-14)


### Features

* **engine:** add audit column injection with additive cascade ([#87](https://github.com/ardent-data/weevr/issues/87)) ([4505c15](https://github.com/ardent-data/weevr/commit/4505c1538a3716ce0222f4a9e65cd22418ff9a86))

## [1.5.0](https://github.com/ardent-data/weevr/compare/weevr-v1.4.0...weevr-v1.5.0) (2026-03-13)


### Features

* **engine:** add thread flow, timeline, and rich result rendering ([#82](https://github.com/ardent-data/weevr/issues/82)) ([55359e4](https://github.com/ardent-data/weevr/commit/55359e40680b59c39e79f90c4c92733a0c5f0bd6))

## [1.4.0](https://github.com/ardent-data/weevr/compare/weevr-v1.3.0...weevr-v1.4.0) (2026-03-13)


### Features

* **engine:** add plan display, DAG visualization, and rich result rendering ([#79](https://github.com/ardent-data/weevr/issues/79)) ([937be3b](https://github.com/ardent-data/weevr/commit/937be3bdfcf445ebc8cd76db73037c3b5d7d16af))

## [1.3.0](https://github.com/ardent-data/weevr/compare/weevr-v1.2.1...weevr-v1.3.0) (2026-03-10)


### Features

* **engine:** defer lookup materialization to schedule-aware group boundaries ([#77](https://github.com/ardent-data/weevr/issues/77)) ([9faa8c8](https://github.com/ardent-data/weevr/commit/9faa8c8a9c85ee75aca26a22f015988a961ec08a))

## [1.2.1](https://github.com/ardent-data/weevr/compare/weevr-v1.2.0...weevr-v1.2.1) (2026-03-05)


### Bug Fixes

* **config:** resolve relative source paths against project root ([#75](https://github.com/ardent-data/weevr/issues/75)) ([c574b68](https://github.com/ardent-data/weevr/commit/c574b68c1146beeff9828a73020727b491a464c4))
* **examples:** create schemas before staging demo tables ([#73](https://github.com/ardent-data/weevr/issues/73)) ([be396dc](https://github.com/ardent-data/weevr/commit/be396dc70d312dbc9e4cd432dc001c6b17adeb52))
* Fabric runtime compatibility and engine bug fixes ([#76](https://github.com/ardent-data/weevr/issues/76)) ([43716e5](https://github.com/ardent-data/weevr/commit/43716e59da7c895e66d415a99bcaea721bec1f5a))

## [1.2.0](https://github.com/ardent-data/weevr/compare/weevr-v1.1.0...weevr-v1.2.0) (2026-03-03)


### Features

* **engine:** add narrow lookup projection, filtering, and key validation ([#65](https://github.com/ardent-data/weevr/issues/65)) ([1db7eeb](https://github.com/ardent-data/weevr/commit/1db7eeb8dc4145b720460ab52de1f61b2df9915d))
* **engine:** expand hash algorithms and add output mode ([#66](https://github.com/ardent-data/weevr/issues/66)) ([311c2a2](https://github.com/ardent-data/weevr/commit/311c2a21d59800a74dc83fc70d01ebfaa898de9a))


### Documentation

* **examples:** add M101 lookups and sample data to Fabcon demos ([#63](https://github.com/ardent-data/weevr/issues/63)) ([d86464b](https://github.com/ardent-data/weevr/commit/d86464b529bf6c8de5fcb6d0eb0b4a9d7e44eaeb))
* **examples:** enhance Fabcon demo configs with narrow lookups and hooks ([#67](https://github.com/ardent-data/weevr/issues/67)) ([2d11bea](https://github.com/ardent-data/weevr/commit/2d11bea90533f1241080366120aef3eb3940ba15))

## [1.1.0](https://github.com/ardent-data/weevr/compare/weevr-v1.0.6...weevr-v1.1.0) (2026-03-02)


### Features

* **engine:** add execution hooks, lookups, and quality gates ([#62](https://github.com/ardent-data/weevr/issues/62)) ([7b1f79b](https://github.com/ardent-data/weevr/commit/7b1f79b663b1110eab786de166b02d39117cea83))
* **examples:** add Fabcon 2026 progressive demo configs ([#60](https://github.com/ardent-data/weevr/issues/60)) ([d11899a](https://github.com/ardent-data/weevr/commit/d11899ad81e7b3bd420e642c3390ee56d3fb3bd0))

## [1.0.6](https://github.com/ardent-data/weevr/compare/weevr-v1.0.5...weevr-v1.0.6) (2026-02-28)


### Bug Fixes

* **ci:** disable D2 plugin cache to prevent gdbm lock error ([#56](https://github.com/ardent-data/weevr/issues/56)) ([2c93721](https://github.com/ardent-data/weevr/commit/2c93721a6b59d2a93221d9b2761bc5ee2ac21e6f))
* **state:** resolve CodeQL warnings for unreachable statements and cyclic imports ([#58](https://github.com/ardent-data/weevr/issues/58)) ([6465540](https://github.com/ardent-data/weevr/commit/6465540f77e4d1b595371289ea7171bf5085c2aa))

## [1.0.5](https://github.com/ardent-data/weevr/compare/weevr-v1.0.4...weevr-v1.0.5) (2026-02-27)


### Bug Fixes

* **ci:** add D2 binary install to release and release-quality workflows ([#54](https://github.com/ardent-data/weevr/issues/54)) ([d7f7760](https://github.com/ardent-data/weevr/commit/d7f77608983f4a10dc1268b749c553a8f655a2b9))

## [1.0.4](https://github.com/ardent-data/weevr/compare/weevr-v1.0.3...weevr-v1.0.4) (2026-02-27)


### Bug Fixes

* **config:** prevent double .weevr extension in project path resolution ([#47](https://github.com/ardent-data/weevr/issues/47)) ([89b429f](https://github.com/ardent-data/weevr/commit/89b429f1425b8389ca0476e61141ef446c805308))
* **engine:** surface thread errors in result detail and summary ([#49](https://github.com/ardent-data/weevr/issues/49)) ([c9fce00](https://github.com/ardent-data/weevr/commit/c9fce00e41b5047c1bb45cbb09145c305c365dbe))


### Documentation

* **site:** add D2 diagrams, architecture guides, and error catalog ([#53](https://github.com/ardent-data/weevr/issues/53)) ([790f63b](https://github.com/ardent-data/weevr/commit/790f63be4d35eedc0f3e48a99cd99e0ef423e37e))

## [1.0.3](https://github.com/ardent-data/weevr/compare/weevr-v1.0.2...weevr-v1.0.3) (2026-02-26)


### Bug Fixes

* **ci:** add production PyPI publishing to release workflow ([#45](https://github.com/ardent-data/weevr/issues/45)) ([0aec813](https://github.com/ardent-data/weevr/commit/0aec813f99305f8bab188aa7727a42547e3fd5b7))

## [1.0.2](https://github.com/ardent-data/weevr/compare/weevr-v1.0.1...weevr-v1.0.2) (2026-02-26)


### Bug Fixes

* **ci:** add root redirect for GitHub Pages docs ([#43](https://github.com/ardent-data/weevr/issues/43)) ([33a7572](https://github.com/ardent-data/weevr/commit/33a7572a492684a513184ad1c30a975d06d27227))

## [1.0.1](https://github.com/ardent-data/weevr/compare/weevr-v1.0.0...weevr-v1.0.1) (2026-02-26)


### Bug Fixes

* **ci:** move docs deployment into release workflow ([#41](https://github.com/ardent-data/weevr/issues/41)) ([8743ba0](https://github.com/ardent-data/weevr/commit/8743ba0e8bc953c643d2278f296e80a9720731da))

## [1.0.0](https://github.com/ardent-data/weevr/compare/weevr-v0.7.4...weevr-v1.0.0) (2026-02-26)


### ⚠ BREAKING CHANGES

* **config:** typed extensions and project-centric context ([#40](https://github.com/ardent-data/weevr/issues/40))

### Features

* **config:** typed extensions and project-centric context ([#40](https://github.com/ardent-data/weevr/issues/40)) ([ece134a](https://github.com/ardent-data/weevr/commit/ece134a4b53d2928674999647ac812ddbd94e7cc))
* **engine:** add advanced transforms, config macros, and naming normalization ([#37](https://github.com/ardent-data/weevr/issues/37)) ([cfefb4c](https://github.com/ardent-data/weevr/commit/cfefb4c92bf524ad1a627b5dc79ecb53256c3f56))

## [0.7.4](https://github.com/ardent-data/weevr/compare/weevr-v0.7.3...weevr-v0.7.4) (2026-02-24)


### Bug Fixes

* **ci:** disable attestations and enable verbose for TestPyPI publish ([#35](https://github.com/ardent-data/weevr/issues/35)) ([a89e38a](https://github.com/ardent-data/weevr/commit/a89e38a91b47087a254303cdef9dfc0e44e7605b))

## [0.7.3](https://github.com/ardent-data/weevr/compare/weevr-v0.7.2...weevr-v0.7.3) (2026-02-24)


### Bug Fixes

* **ci:** merge publish into release workflow ([#33](https://github.com/ardent-data/weevr/issues/33)) ([d5a32da](https://github.com/ardent-data/weevr/commit/d5a32daa269df7ec2505e08c93e043f72f555796))

## [0.7.2](https://github.com/ardent-data/weevr/compare/weevr-v0.7.1...weevr-v0.7.2) (2026-02-24)


### Bug Fixes

* **ci:** trigger publish on release event instead of tag push ([#31](https://github.com/ardent-data/weevr/issues/31)) ([4ad3d3a](https://github.com/ardent-data/weevr/commit/4ad3d3a728a64c6819c115b96c28aa23ce7ac3e2))

## [0.7.1](https://github.com/ardent-data/weevr/compare/weevr-v0.7.0...weevr-v0.7.1) (2026-02-24)


### Bug Fixes

* **ci:** correct publish workflow tag pattern ([#29](https://github.com/ardent-data/weevr/issues/29)) ([8244f5e](https://github.com/ardent-data/weevr/commit/8244f5ec39aa941ed6ea3f5dc0079377383b97b6))

## [0.7.0](https://github.com/ardent-data/weevr/compare/weevr-v0.6.0...weevr-v0.7.0) (2026-02-24)


### Features

* **engine:** add incremental processing with watermark persistence and CDC support ([#27](https://github.com/ardent-data/weevr/issues/27)) ([6bf54f7](https://github.com/ardent-data/weevr/commit/6bf54f7da281e65a69a17356e146e5df195f63b2))

## [0.6.0](https://github.com/ardent-data/weevr/compare/weevr-v0.5.1...weevr-v0.6.0) (2026-02-23)


### Features

* **api:** add Context-based Python API with run/load and verification modes ([#25](https://github.com/ardent-data/weevr/issues/25)) ([4c4b57f](https://github.com/ardent-data/weevr/commit/4c4b57f31b82db3b75e1fc5ac26e953a0a566f04))

## [0.5.1](https://github.com/ardent-data/weevr/compare/weevr-v0.5.0...weevr-v0.5.1) (2026-02-23)


### Documentation

* **readme:** update status and capabilities to reflect implemented milestones ([#23](https://github.com/ardent-data/weevr/issues/23)) ([a681ad8](https://github.com/ardent-data/weevr/commit/a681ad80951306d937927ed90465f51d4facc4d3))

## [0.5.0](https://github.com/ardent-data/weevr/compare/weevr-v0.4.0...weevr-v0.5.0) (2026-02-23)


### Features

* **engine:** add telemetry, validation, and assertion execution ([#21](https://github.com/ardent-data/weevr/issues/21)) ([3de36b0](https://github.com/ardent-data/weevr/commit/3de36b099d63d8cff90d421074a37e6a8a65c3c1))

## [0.4.0](https://github.com/ardent-data/weevr/compare/weevr-v0.3.1...weevr-v0.4.0) (2026-02-23)


### Features

* **engine:** add DAG orchestration for weave and loom execution ([#19](https://github.com/ardent-data/weevr/issues/19)) ([99964a2](https://github.com/ardent-data/weevr/commit/99964a25ba088c89516866f3c99afd4ff527e3a3))

## [0.3.1](https://github.com/ardent-data/weevr/compare/weevr-v0.3.0...weevr-v0.3.1) (2026-02-21)


### Bug Fixes

* **devcontainer:** update image and add node feature to resolve yarn GPG error ([#16](https://github.com/ardent-data/weevr/issues/16)) ([00a3346](https://github.com/ardent-data/weevr/commit/00a3346e167f38de8dd767cb75e7e3931b246481))

## [0.3.0](https://github.com/ardent-data/weevr/compare/weevr-v0.2.0...weevr-v0.3.0) (2026-02-20)


### Features

* **engine:** add thread execution pipeline with source readers, transforms, and Delta writers ([#13](https://github.com/ardent-data/weevr/issues/13)) ([3fc7857](https://github.com/ardent-data/weevr/commit/3fc78577ead715798471ddc4c17f53fd6e50d44f))

## [0.2.0](https://github.com/ardent-data/weevr/compare/weevr-v0.1.2...weevr-v0.2.0) (2026-02-19)


### Features

* **config:** add error hierarchy and config loading pipeline ([#10](https://github.com/ardent-data/weevr/issues/10)) ([0db6c4f](https://github.com/ardent-data/weevr/commit/0db6c4fefacd82ba76b2507eb59d21d238b8a5d8))
* **model:** add typed domain object model with config hydration ([#11](https://github.com/ardent-data/weevr/issues/11)) ([60fa407](https://github.com/ardent-data/weevr/commit/60fa407eb245f2899bce4a6d8960c22bf70d8f13))

## [0.1.2](https://github.com/ardent-data/weevr/compare/weevr-v0.1.1...weevr-v0.1.2) (2026-02-10)


### Bug Fixes

* **ci:** sync uv.lock version on release ([#7](https://github.com/ardent-data/weevr/issues/7)) ([7e0a45c](https://github.com/ardent-data/weevr/commit/7e0a45c729179aa6c5ba6b47aab4e80d3c72525f))

## [0.1.1](https://github.com/ardent-data/weevr/compare/weevr-v0.1.0...weevr-v0.1.1) (2026-02-10)


### Documentation

* **readme:** align with technical specification ([#5](https://github.com/ardent-data/weevr/issues/5)) ([8df6f8c](https://github.com/ardent-data/weevr/commit/8df6f8c8090c15ddd76ca274b90aee07b44165d3))
