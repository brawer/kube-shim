# Changelog

## [0.5.3](https://github.com/brawer/kube-shim/compare/v0.5.2...v0.5.3) (2026-12-05)


### 🐞 Bug Fixes

* fill the Pod and Node fields kubectl get prints ([#159](https://github.com/brawer/kube-shim/issues/159)) ([#165](https://github.com/brawer/kube-shim/issues/165)) ([9bd5d64](https://github.com/brawer/kube-shim/commit/9bd5d64695616d1858d99f7a123e700267b30e4b))
* give the synthetic Pod a container so kubectl logs works ([#163](https://github.com/brawer/kube-shim/issues/163)) ([ab3b654](https://github.com/brawer/kube-shim/commit/ab3b654698978457619eb55bcccee105b97faa16))
* give the synthetic Pod a spec.containers entry so kubectl logs works ([#155](https://github.com/brawer/kube-shim/issues/155)) ([ab3b654](https://github.com/brawer/kube-shim/commit/ab3b654698978457619eb55bcccee105b97faa16))
* reject a /log ?container= that isn't the pod's container ([#164](https://github.com/brawer/kube-shim/issues/164)) ([3b45123](https://github.com/brawer/kube-shim/commit/3b45123e4219a8412b6464d10f4b5334efe6fee1))
* show why a worker never accepted SSH in ContainerConfiguring ([#161](https://github.com/brawer/kube-shim/issues/161)) ([1827ce1](https://github.com/brawer/kube-shim/commit/1827ce10e6a1abbbbd5e5120bdf0421e37acca3d)), closes [#160](https://github.com/brawer/kube-shim/issues/160)

## [0.5.2](https://github.com/brawer/kube-shim/compare/v0.5.1...v0.5.2) (2026-11-26)


### 🆕 Enhancements

* answer kubectl get with server-side Tables ([#158](https://github.com/brawer/kube-shim/issues/158)) ([6e4c733](https://github.com/brawer/kube-shim/commit/6e4c733347ce7ac0094b26a1df8647764eb9aa71))


### 🐞 Bug Fixes

* return the metadata Kubernetes would for Jobs ([#156](https://github.com/brawer/kube-shim/issues/156)) ([b234325](https://github.com/brawer/kube-shim/commit/b234325b5d4557d3bed93c672e7a5cd3e9aa5827)), closes [#154](https://github.com/brawer/kube-shim/issues/154)

## [0.5.1](https://github.com/brawer/kube-shim/compare/v0.5.0...v0.5.1) (2026-11-10)


### 🆕 Enhancements

* keep whether a run failed when it is removed from history ([#151](https://github.com/brawer/kube-shim/issues/151)) ([9a2988e](https://github.com/brawer/kube-shim/commit/9a2988ec708ca4329d5793738e3fd613418bdad1))
* list CronJobs with last and next run on the status page ([#149](https://github.com/brawer/kube-shim/issues/149)) ([0d85692](https://github.com/brawer/kube-shim/commit/0d856924864f634af7aa769901c4a1054da6ca1e)), closes [#127](https://github.com/brawer/kube-shim/issues/127)


### 🐞 Bug Fixes

* charge every job for the resources it created, and name them in the cost report ([5957b86](https://github.com/brawer/kube-shim/commit/5957b866e6a1e4e0651e521d3c14d32c9d9742e6)), closes [#148](https://github.com/brawer/kube-shim/issues/148)
* give the boot disk and each volume size their own SkuPriceId ([783d8d7](https://github.com/brawer/kube-shim/commit/783d8d760427d8b62b36149107e0c75c65783743))


### 📚 Documentation

* correct the Phase 14a note on the CapacityReservationStatus validator failure ([#153](https://github.com/brawer/kube-shim/issues/153)) ([de3c23a](https://github.com/brawer/kube-shim/commit/de3c23a2ae83c92260b09b6721123473fb70cbd1))

## [0.5.0](https://github.com/brawer/kube-shim/compare/v0.4.3...v0.5.0) (2026-11-08)


### ⚠ BREAKING CHANGES

* **tofu:** a host created with the old default is replaced on the next apply unless the calling config sets plan = "1xCPU-1GB". See the module README's "Plan and boot disk" for keeping or moving a host.

### 🆕 Enhancements

* remove finished jobs per ttlSecondsAfterFinished and CronJob history limits ([#146](https://github.com/brawer/kube-shim/issues/146)) ([bfb9b67](https://github.com/brawer/kube-shim/commit/bfb9b67d4682a4c06d8d348a427f9e50cb91ab6b))
* shrink the database file after removing old jobs ([#147](https://github.com/brawer/kube-shim/issues/147)) ([a10a5eb](https://github.com/brawer/kube-shim/commit/a10a5eb96cba83c523ef1cca90b37cea0d5a70bd))
* **tofu:** run the host on STARTER-1xCPU-1GB with its included 10 GB disk ([#144](https://github.com/brawer/kube-shim/issues/144)) ([97560ff](https://github.com/brawer/kube-shim/commit/97560ff8d65cd6d6f741685bc97a035dbff5fdcf))

## [0.4.3](https://github.com/brawer/kube-shim/compare/v0.4.2...v0.4.3) (2026-11-07)


### 🐞 Bug Fixes

* accept DNS replies through the stateless UpCloud firewall ([#140](https://github.com/brawer/kube-shim/issues/140)) ([64ffb5b](https://github.com/brawer/kube-shim/commit/64ffb5b390936fb0f163d5075848904e8966c579)), closes [#138](https://github.com/brawer/kube-shim/issues/138)
* merge pod log stdout and stderr in timestamp order ([#142](https://github.com/brawer/kube-shim/issues/142)) ([54e6d50](https://github.com/brawer/kube-shim/commit/54e6d50f60ee7afde7c7f2a26178d25aee525f73))

## [0.4.2](https://github.com/brawer/kube-shim/compare/v0.4.1...v0.4.2) (2026-11-07)


### 🆕 Enhancements

* support timestamps and other PodLogOptions on pod logs ([#137](https://github.com/brawer/kube-shim/issues/137)) ([222fe2b](https://github.com/brawer/kube-shim/commit/222fe2bebf1be7ad6ba3f54f0b97e4d4155eb6ad))
* support timestamps, tailLines, sinceSeconds/sinceTime and limitBytes on pod logs ([222fe2b](https://github.com/brawer/kube-shim/commit/222fe2bebf1be7ad6ba3f54f0b97e4d4155eb6ad)), closes [#131](https://github.com/brawer/kube-shim/issues/131)


### 🐞 Bug Fixes

* don't wait for a volume device when the job has no volume ([#136](https://github.com/brawer/kube-shim/issues/136)) ([6ba62e1](https://github.com/brawer/kube-shim/commit/6ba62e13b275bd1e81e25b9920ae130af89a0ea3)), closes [#135](https://github.com/brawer/kube-shim/issues/135)
* give job containers explicit DNS servers and report worker status on failure ([#134](https://github.com/brawer/kube-shim/issues/134)) ([72e0125](https://github.com/brawer/kube-shim/commit/72e01257ade9d3aac2af4985a04c02af531e10d9)), closes [#130](https://github.com/brawer/kube-shim/issues/130)
* stop timing out running containers after 5 minutes ([#132](https://github.com/brawer/kube-shim/issues/132)) ([fa8f665](https://github.com/brawer/kube-shim/commit/fa8f66515394a82dc2be14ec4c0c731b88b09f43)), closes [#129](https://github.com/brawer/kube-shim/issues/129)

## [0.4.1](https://github.com/brawer/kube-shim/compare/v0.4.0...v0.4.1) (2026-11-07)


### 🆕 Enhancements

* count finished job runs by result in /metrics ([#123](https://github.com/brawer/kube-shim/issues/123)) ([ef92be1](https://github.com/brawer/kube-shim/commit/ef92be125c8894091036267cbee43bec17a5a74e)), closes [#120](https://github.com/brawer/kube-shim/issues/120)


### 🐞 Bug Fixes

* apply Kubernetes' CronJob defaults so OpenTofu plans converge ([#122](https://github.com/brawer/kube-shim/issues/122)) ([33c3155](https://github.com/brawer/kube-shim/commit/33c3155f13a0b30a2165ed6c4d38fd7b904a716d)), closes [#119](https://github.com/brawer/kube-shim/issues/119)
* include the container's stderr in job logs ([#125](https://github.com/brawer/kube-shim/issues/125)) ([d0fe7f8](https://github.com/brawer/kube-shim/commit/d0fe7f8578eaf9938a21c2dca8bdbf621299205a)), closes [#121](https://github.com/brawer/kube-shim/issues/121)
* report a finished run's real outcome once it is archived ([#126](https://github.com/brawer/kube-shim/issues/126)) ([52ef378](https://github.com/brawer/kube-shim/commit/52ef378a9fcce7344ea71c5211506f0536b7a980))
* shut down cleanly on SIGTERM instead of waiting for SIGKILL ([#128](https://github.com/brawer/kube-shim/issues/128)) ([fe85f6b](https://github.com/brawer/kube-shim/commit/fe85f6bc1c89ae7d8967bddd844930563f08abc1)), closes [#118](https://github.com/brawer/kube-shim/issues/118)

## [0.4.0](https://github.com/brawer/kube-shim/compare/v0.3.4...v0.4.0) (2026-11-07)


### ⚠ BREAKING CHANGES

* **tofu:** api_token_count is replaced by api_tokens, and the api_tokens output is a map instead of a list. The default is one token named "default". Existing tokens get new values on upgrade.

### 🆕 Enhancements

* accept Kubernetes protobuf request bodies ([#112](https://github.com/brawer/kube-shim/issues/112)) ([e5796af](https://github.com/brawer/kube-shim/commit/e5796af62f92197c43a6e1d4a822d13655a7b5ee)), closes [#106](https://github.com/brawer/kube-shim/issues/106)
* honor CronJob suspend and startingDeadlineSeconds, support updates ([d19e21f](https://github.com/brawer/kube-shim/commit/d19e21f944c77b5a2dc5bb3531bf351819464440))
* support Secret updates with JSON Patch ([#113](https://github.com/brawer/kube-shim/issues/113)) ([439f7f9](https://github.com/brawer/kube-shim/commit/439f7f9a693513908c38df41891d8cf0f2ca006d))
* **tofu:** key API tokens by name so any one can be retired ([#114](https://github.com/brawer/kube-shim/issues/114)) ([f53b2a6](https://github.com/brawer/kube-shim/commit/f53b2a6ee9668c2e1af92f4fb22b6d49cb1bbf03)), closes [#102](https://github.com/brawer/kube-shim/issues/102)


### 🐞 Bug Fixes

* fire CronJobs on day-of-month OR day-of-week, as Kubernetes does ([#116](https://github.com/brawer/kube-shim/issues/116)) ([bc3e2af](https://github.com/brawer/kube-shim/commit/bc3e2af553e34f6a7858d2b9ab4cd942f870d86f)), closes [#110](https://github.com/brawer/kube-shim/issues/110)
* read CronJob day-of-week numbers the way POSIX cron does ([#108](https://github.com/brawer/kube-shim/issues/108)) ([9f21473](https://github.com/brawer/kube-shim/commit/9f21473c14df139b06d8e81aa938fa057524d6c7))
* reject CronJobs with an unparseable schedule at admission ([#115](https://github.com/brawer/kube-shim/issues/115)) ([4a580ab](https://github.com/brawer/kube-shim/commit/4a580abbe90db0141dbbdd02b76dc692172e095c)), closes [#111](https://github.com/brawer/kube-shim/issues/111)
* **tofu:** keep secrets out of the host's user_data ([#117](https://github.com/brawer/kube-shim/issues/117)) ([d6959ad](https://github.com/brawer/kube-shim/commit/d6959ad9f7967fbc55555fdccb8b7fb8a3ee04de)), closes [#103](https://github.com/brawer/kube-shim/issues/103)

## [0.3.4](https://github.com/brawer/kube-shim/compare/v0.3.3...v0.3.4) (2026-11-06)


### 🆕 Enhancements

* **tofu:** update config and image tag in place over SSH ([d477fcf](https://github.com/brawer/kube-shim/commit/d477fcf23ffd9196ad46a7c4fcbc72618023fcb8))

## [0.3.3](https://github.com/brawer/kube-shim/compare/v0.3.2...v0.3.3) (2026-11-06)


### 🆕 Enhancements

* serve Prometheus /metrics with shim and worker VM memory stats ([9cc2187](https://github.com/brawer/kube-shim/commit/9cc2187d4bb3f355ea5561d422075254d0f76da5))

## [0.3.2](https://github.com/brawer/kube-shim/compare/v0.3.1...v0.3.2) (2026-11-06)


### 🆕 Enhancements

* implement runAsNonRoot ([6b968da](https://github.com/brawer/kube-shim/commit/6b968da8623e1b9cacebce2d5412cfb8cd181087))
* run job containers in a user namespace, map allowPrivilegeEscalation ([304c00d](https://github.com/brawer/kube-shim/commit/304c00d283ce9bd935c5b01dee42ce09eac43b71))

## [0.3.1](https://github.com/brawer/kube-shim/compare/v0.3.0...v0.3.1) (2026-11-06)


### 🐞 Bug Fixes

* accept the no-op securityContext/volumeMount defaults the OpenTofu kubernetes provider sends ([e5009be](https://github.com/brawer/kube-shim/commit/e5009be45b968ebc26f8bcbae0fffc6d9a9e6b04)), closes [#92](https://github.com/brawer/kube-shim/issues/92)

## [0.3.0](https://github.com/brawer/kube-shim/compare/v0.2.9...v0.3.0) (2026-11-06)


### ⚠ BREAKING CHANGES

* any other securityContext field (runAsNonRoot, capabilities, ...), any other option on the scratch volume's mount, and runAsGroup without runAsUser are now rejected at admission instead of being silently ignored.
* `api_version` is no longer accepted or returned; send `apiVersion`. Secret `data` values must be base64-encoded; use `stringData` for plain values.

### 🆕 Enhancements

* honor securityContext (fsGroup, runAsUser, readOnlyRootFilesystem) and mountPath ([296e07f](https://github.com/brawer/kube-shim/commit/296e07f110388201cf968e04e159108293449dc2)), closes [#86](https://github.com/brawer/kube-shim/issues/86)
* pass multi-line env values to the container as podman secrets ([c71305b](https://github.com/brawer/kube-shim/commit/c71305b97d84d291c9eca18c35db2586ffdc16cb))
* pick worker plans from UpCloud's synced plan catalog ([9ff332e](https://github.com/brawer/kube-shim/commit/9ff332e08c914352f91c5e9b2b31d7f6e76171a8))
* resolve Secret and fieldRef env vars, deliver them over SSH ([dfeec08](https://github.com/brawer/kube-shim/commit/dfeec08c8345f029542f1ef616e5c1a4e989c5e6))
* use Kubernetes' camelCase field names and accept Secret stringData ([2af4c01](https://github.com/brawer/kube-shim/commit/2af4c014ec0cc6264feb80d23bc13dcc4413da69))


### 🐞 Bug Fixes

* **tofu:** start the quadlet unit instead of enabling it ([412e495](https://github.com/brawer/kube-shim/commit/412e495423380a1c049eede9bdeb1e4677cb267b))


### 🚧 Maintenance

* give smoke test 30 s to become ready instead of 5 s ([5f6d4d9](https://github.com/brawer/kube-shim/commit/5f6d4d937c9ac2be7e4d61ef77a5d5d75fdf17c9))

## [0.2.9](https://github.com/brawer/kube-shim/compare/v0.2.8...v0.2.9) (2026-11-06)


### 🐞 Bug Fixes

* **tofu:** run apt non-interactively in first-boot cloud-init ([81ff303](https://github.com/brawer/kube-shim/commit/81ff3033f257bf236c66f16d96e58380126837c4))


### 📚 Documentation

* **tofu:** user_data is RequiresReplace -- any input change replaces the server ([b58d048](https://github.com/brawer/kube-shim/commit/b58d048766b5f596f1707fa472b8cf52d371c7c1))

## [0.2.8](https://github.com/brawer/kube-shim/compare/v0.2.7...v0.2.8) (2026-10-15)


### 🆕 Enhancements

* add tofu/ -- a reusable OpenTofu module to provision kube-shim on UpCloud ([12c8724](https://github.com/brawer/kube-shim/commit/12c87243675e8a0c1e539dc0985090666cc95e76))


### 🐞 Bug Fixes

* address review on the OpenTofu module (real bug + dual-stack + cleanup) ([1f1c710](https://github.com/brawer/kube-shim/commit/1f1c7109719093b965c869fe0e30cc5346fe2980))
* address second round of review on the OpenTofu module ([6045d4d](https://github.com/brawer/kube-shim/commit/6045d4d834cfc7cea647273e615e87aee85dce98))

## [0.2.7](https://github.com/brawer/kube-shim/compare/v0.2.6...v0.2.7) (2026-10-13)


### 🆕 Enhancements

* Phase 16 -- resource naming correctness fix + manual orphan cleanup ([e25adf6](https://github.com/brawer/kube-shim/commit/e25adf6d26038c01853058c4551d19ee49bec413))


### 🐞 Bug Fixes

* widen two more budget test tolerances missed by ac7db27 ([aced007](https://github.com/brawer/kube-shim/commit/aced007c1fcb2aef5176bb118d1d1d8515f792b9))

## [0.2.6](https://github.com/brawer/kube-shim/compare/v0.2.5...v0.2.6) (2026-10-12)


### 🆕 Enhancements

* Phase 15 -- public status page + health endpoints ([65cf688](https://github.com/brawer/kube-shim/commit/65cf68841234052e75111be1494ebcdc7f913715))


### 🐞 Bug Fixes

* record a queryable event when a CronJob run is skipped for budget ([51da41e](https://github.com/brawer/kube-shim/commit/51da41e8978806c6fa2e03a913eea9e89b760e0d))
* settle_accrual must advance last_accrual_at even while disabled ([07b8899](https://github.com/brawer/kube-shim/commit/07b8899d1f62708358ff06f4294eef6936c01c2b))

## [0.2.5](https://github.com/brawer/kube-shim/compare/v0.2.4...v0.2.5) (2026-10-11)


### 🆕 Enhancements

* move the budget guard to admission time, remove BudgetWait ([cf356c2](https://github.com/brawer/kube-shim/commit/cf356c24e4d2c19a6625476a499dac471348c173))


### 🐞 Bug Fixes

* use the real ValidatingAdmissionPolicy denial shape, not webhook's ([e41ad25](https://github.com/brawer/kube-shim/commit/e41ad25d9343e2786e8b9adda98a9a041262f79a))
* widen four budget test tolerances against real accrual drift ([ac7db27](https://github.com/brawer/kube-shim/commit/ac7db27e5919d509a95d78709b60f3547d0f9dc5))

## [0.2.4](https://github.com/brawer/kube-shim/compare/v0.2.3...v0.2.4) (2026-10-10)


### 🆕 Enhancements

* allow negative budget top-ups to correct over-generous ones ([0e42019](https://github.com/brawer/kube-shim/commit/0e420197b72a3797204567a88be110475d7352fb))
* Phase 14b -- rolling budget guard, top-up, and mutable settings ([4b762a2](https://github.com/brawer/kube-shim/commit/4b762a2abde09ff4faf1e90501b0612455f82bb7))


### 🐞 Bug Fixes

* record entering BudgetWait as a Warning event, not Normal ([b4c8f99](https://github.com/brawer/kube-shim/commit/b4c8f9999637842cf75cc7cfe574b12753b3ef5f))

## [0.2.3](https://github.com/brawer/kube-shim/compare/v0.2.2...v0.2.3) (2026-10-08)


### 🆕 Enhancements

* Phase 14a -- pricing, cost tracking, and a real FOCUS cost report ([#61](https://github.com/brawer/kube-shim/issues/61)) ([745755b](https://github.com/brawer/kube-shim/commit/745755bf7a2ce6f238833ec9b7afb3c672b64569))


### 🐞 Bug Fixes

* use kube-shim.brawer.ch, not kube-shim.io, in the admission webhook name ([#58](https://github.com/brawer/kube-shim/issues/58)) ([4a6419a](https://github.com/brawer/kube-shim/commit/4a6419a85e2ea6ea97752f18a3c6cb1a2ad4fbba))


### 📚 Documentation

* don't hardcode EUR as UpCloud's billing currency, read it from the API ([#60](https://github.com/brawer/kube-shim/issues/60)) ([70c46e2](https://github.com/brawer/kube-shim/commit/70c46e20806d59d3a18a74c81836b18c11195a98))
* record live verification of v0.2.2 against kube-shim.brawer.ch ([#56](https://github.com/brawer/kube-shim/issues/56)) ([37a06ca](https://github.com/brawer/kube-shim/commit/37a06cadf204af64371810ce47b50b33c1f1f79f))
* split Phase 14 into cost tracking (14a) and budget enforcement (14b) ([#59](https://github.com/brawer/kube-shim/issues/59)) ([c3a0bb3](https://github.com/brawer/kube-shim/commit/c3a0bb322b99f8e911a081d721a3c9cf15910e66))

## [0.2.2](https://github.com/brawer/kube-shim/compare/v0.2.1...v0.2.2) (2026-10-05)


### 🆕 Enhancements

* standalone batch/v1 Jobs, not only CronJob-spawned runs ([#55](https://github.com/brawer/kube-shim/issues/55)) ([4f6e941](https://github.com/brawer/kube-shim/commit/4f6e941c4c364d7112ad73f7009a4acc6a9c60f3))


### 📚 Documentation

* plan Phase 13 -- standalone batch/v1 Jobs ([#53](https://github.com/brawer/kube-shim/issues/53)) ([aefda0f](https://github.com/brawer/kube-shim/commit/aefda0f08a826deaba62c25e6d74f32919a392e7))

## [0.2.1](https://github.com/brawer/kube-shim/compare/v0.2.0...v0.2.1) (2026-10-05)


### 🆕 Enhancements

* real worker-VM metrics over SSH, replacing the request-based estimate ([#50](https://github.com/brawer/kube-shim/issues/50)) ([adc63f4](https://github.com/brawer/kube-shim/commit/adc63f43f2b1551d3d568985f69105375ec70a04))


### 📚 Documentation

* plan Phase 17 -- Prometheus /metrics (self-instrumentation + worker-VM VM stats) ([#51](https://github.com/brawer/kube-shim/issues/51)) ([e4330cc](https://github.com/brawer/kube-shim/commit/e4330cc43f3d0b0fdc5018b79f1556cfdc0a974f))
* plan Phase 17 -- Prometheus /metrics (shim self-instrumentation + worker-VM virtual-memory stats) ([e4330cc](https://github.com/brawer/kube-shim/commit/e4330cc43f3d0b0fdc5018b79f1556cfdc0a974f))

## [0.2.0](https://github.com/brawer/kube-shim/compare/v0.1.13...v0.2.0) (2026-10-04)


### 🆕 Enhancements

* Events + Metrics APIs (Phase 12) ([#46](https://github.com/brawer/kube-shim/issues/46)) ([19560f9](https://github.com/brawer/kube-shim/commit/19560f933cdac877799363c90a89a0bfa481e06f))
* honor resources.limits on the worker VM, to de-risk migration to real k8s ([#48](https://github.com/brawer/kube-shim/issues/48)) ([b30381c](https://github.com/brawer/kube-shim/commit/b30381c36c6c29565dd893fd19502f53d23f692c))


### 🚧 Maintenance

* release as 0.2.0 ([#49](https://github.com/brawer/kube-shim/issues/49)) ([776f5d6](https://github.com/brawer/kube-shim/commit/776f5d690fbeff7da5d2edbc0953a492f1fd99e0))

## [0.1.13](https://github.com/brawer/kube-shim/compare/v0.1.12...v0.1.13) (2026-10-04)


### 🐞 Bug Fixes

* stop worker VMs before deleting them (UpCloud rejects delete on a running server) ([#45](https://github.com/brawer/kube-shim/issues/45)) ([c5edf38](https://github.com/brawer/kube-shim/commit/c5edf38f6db25c9fb4c52920d274bc66a5cfb8b7))


### 📚 Documentation

* update README past Phase 1, point to the implementation plan ([#43](https://github.com/brawer/kube-shim/issues/43)) ([3583e9f](https://github.com/brawer/kube-shim/commit/3583e9f737dce66abc8bf54a426221b0b5a3aba6))

## [0.1.12](https://github.com/brawer/kube-shim/compare/v0.1.11...v0.1.12) (2026-10-02)


### 🆕 Enhancements

* idempotent retries, deadline/timeout enforcement, network timeouts (Phase 11) ([#41](https://github.com/brawer/kube-shim/issues/41)) ([5263836](https://github.com/brawer/kube-shim/commit/526383675c64db24aefb5ce9ad1bca912d0038c0))

## [0.1.11](https://github.com/brawer/kube-shim/compare/v0.1.10...v0.1.11) (2026-09-29)


### 🆕 Enhancements

* real SSH-based log streaming and exit-code capture (Phase 10) ([#39](https://github.com/brawer/kube-shim/issues/39)) ([42b9b22](https://github.com/brawer/kube-shim/commit/42b9b221d9cbcd851ca9528006661587a172d6e7))

## [0.1.10](https://github.com/brawer/kube-shim/compare/v0.1.9...v0.1.10) (2026-09-29)


### 🐞 Bug Fixes

* Containerfile missing bootstrap/cloud-init-template.sh ([#37](https://github.com/brawer/kube-shim/issues/37)) ([2ad092b](https://github.com/brawer/kube-shim/commit/2ad092b63ab54b15021198af775a12e6fddc8681))
* Containerfile release build missing bootstrap/cloud-init-template.sh ([2ad092b](https://github.com/brawer/kube-shim/commit/2ad092b63ab54b15021198af775a12e6fddc8681))

## [0.1.9](https://github.com/brawer/kube-shim/compare/v0.1.8...v0.1.9) (2026-09-27)


### 🆕 Enhancements

* real VM provisioning, cloud-init, firewall isolation (Phase 9) ([#36](https://github.com/brawer/kube-shim/issues/36)) ([4c4ce22](https://github.com/brawer/kube-shim/commit/4c4ce2208d058c2010535c53f2abd25c91e035db))


### 🐞 Bug Fixes

* cd to / before the podman-unshare chown step in provision.sh ([ba49500](https://github.com/brawer/kube-shim/commit/ba49500f998b7e8b7769b2b52a842b0a11a281e1))
* provision.sh chdir failure when run from /root ([#34](https://github.com/brawer/kube-shim/issues/34)) ([ba49500](https://github.com/brawer/kube-shim/commit/ba49500f998b7e8b7769b2b52a842b0a11a281e1))

## [0.1.8](https://github.com/brawer/kube-shim/compare/v0.1.7...v0.1.8) (2026-09-20)


### 🆕 Enhancements

* real UpCloud volume operations, orphan scanning (Phase 8) ([#32](https://github.com/brawer/kube-shim/issues/32)) ([137d447](https://github.com/brawer/kube-shim/commit/137d447c62c75b13bfdac8e71c5ff28a0708ca7e))

## [0.1.7](https://github.com/brawer/kube-shim/compare/v0.1.6...v0.1.7) (2026-09-18)


### 🆕 Enhancements

* UpCloud CloudProvider integration, dry-run mode (Phase 7) ([#30](https://github.com/brawer/kube-shim/issues/30)) ([926b4b4](https://github.com/brawer/kube-shim/commit/926b4b405738fda63764516c800faf0c94870a3a))

## [0.1.6](https://github.com/brawer/kube-shim/compare/v0.1.5...v0.1.6) (2026-09-18)


### 🆕 Enhancements

* reconciliation loop skeleton (Phase 6) ([#28](https://github.com/brawer/kube-shim/issues/28)) ([7311c2f](https://github.com/brawer/kube-shim/commit/7311c2fc9d9281d5acd92ef3f233f69b8dabaf44))

## [0.1.5](https://github.com/brawer/kube-shim/compare/v0.1.4...v0.1.5) (2026-09-18)


### 🆕 Enhancements

* generic ephemeral volumes + CronJob admission checks (Phase 5) ([#26](https://github.com/brawer/kube-shim/issues/26)) ([cdf7ca7](https://github.com/brawer/kube-shim/commit/cdf7ca71ed1146bb4197120b698468512a6fc662))

## [0.1.4](https://github.com/brawer/kube-shim/compare/v0.1.3...v0.1.4) (2026-09-18)


### 🐞 Bug Fixes

* ACME challenge-responder deadlock + sysctl value ([#24](https://github.com/brawer/kube-shim/issues/24)) ([0877242](https://github.com/brawer/kube-shim/commit/0877242ba24e2005639c377dc20ce310390c1146))

## [0.1.3](https://github.com/brawer/kube-shim/compare/v0.1.2...v0.1.3) (2026-09-18)


### 🆕 Enhancements

* automatic TLS via ACME (Phase 4) ([#23](https://github.com/brawer/kube-shim/issues/23)) ([f334c4a](https://github.com/brawer/kube-shim/commit/f334c4ab6561e3b9d570fd710262920b4913edd2))


### 🐞 Bug Fixes

* gitignore the local secrets/ directory ([#17](https://github.com/brawer/kube-shim/issues/17)) ([e6ce0f2](https://github.com/brawer/kube-shim/commit/e6ce0f2737cfe8131795ec4836e67944296c7b81))


### 📚 Documentation

* fold ACME/UpCloud/ephemeral-volumes design round into the plan ([#20](https://github.com/brawer/kube-shim/issues/20)) ([1302dd3](https://github.com/brawer/kube-shim/commit/1302dd336171f3e51e904435793028a78a7c72b6))
* fold the ACME/UpCloud/ephemeral-volumes design round into the plan ([1302dd3](https://github.com/brawer/kube-shim/commit/1302dd336171f3e51e904435793028a78a7c72b6))
* move public status page onto :443, add z-pages, defer /metrics ([#21](https://github.com/brawer/kube-shim/issues/21)) ([16071fd](https://github.com/brawer/kube-shim/commit/16071fddd1e15ec7f6cab1a129e2265d39832bec))
* record verified rootless-podman privileged-port finding (Phase 4) ([#22](https://github.com/brawer/kube-shim/issues/22)) ([ebb25e0](https://github.com/brawer/kube-shim/commit/ebb25e0de6c83a46d5e019792fdfaed4a4572792))
* switch worker containers to podman, enable auto-update for kube-shim.brawer.ch ([#18](https://github.com/brawer/kube-shim/issues/18)) ([92293a3](https://github.com/brawer/kube-shim/commit/92293a3e5d97e51deca2fb8a5f121267f2cd2c95))

## [0.1.2](https://github.com/brawer/kube-shim/compare/v0.1.1...v0.1.2) (2026-09-16)


### 🆕 Enhancements

* multi-arch podman-based release build with attest provenance ([#15](https://github.com/brawer/kube-shim/issues/15)) ([802f9ee](https://github.com/brawer/kube-shim/commit/802f9ee5043c9ec571acb09725530d880a6bc678))


### 🐞 Bug Fixes

* commit Cargo.lock so release builds actually work ([#13](https://github.com/brawer/kube-shim/issues/13)) ([29cba19](https://github.com/brawer/kube-shim/commit/29cba1975eb58adedafb792ec944994e5588f31d))

## [0.1.1](https://github.com/brawer/kube-shim/compare/v0.1.0...v0.1.1) (2026-09-16)


### 🆕 Enhancements

* add release-please for automated versioning and releases ([#11](https://github.com/brawer/kube-shim/issues/11)) ([f8e659c](https://github.com/brawer/kube-shim/commit/f8e659cf37bd321e9059f6ceb1c6a9c99a014bd9))
