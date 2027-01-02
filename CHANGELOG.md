# Changelog

## [0.2.0](https://github.com/mikomiel/deploy-guard/compare/v0.1.0...v0.2.0) (2027-01-02)


### Features

* **api,config,daemon,cli:** add read-only mTLS API and status/queue/delivery commands ([#76](https://github.com/mikomiel/deploy-guard/issues/76)) ([5fa420d](https://github.com/mikomiel/deploy-guard/commit/5fa420d4c84dfca8d345e23d7016258e3ca00926))
* **config,store,daemon:** add target shadow/execute mode and decision records ([#74](https://github.com/mikomiel/deploy-guard/issues/74)) ([25ff475](https://github.com/mikomiel/deploy-guard/commit/25ff475c23efecaa97e8c78802a0aacadfe4f0c8))
* **config:** load strict TOML configuration and replace YAML example ([#66](https://github.com/mikomiel/deploy-guard/issues/66)) ([71ec96a](https://github.com/mikomiel/deploy-guard/commit/71ec96a703d164a3376320ed686e732365dd875b))
* **daemon,cli:** add daemon command, supervisor entry point, state lock, and event logging ([#69](https://github.com/mikomiel/deploy-guard/issues/69)) ([ec9204e](https://github.com/mikomiel/deploy-guard/commit/ec9204e3c41d6e98abcf70803a637f6d2624eb36))
* **daemon,config,driver:** add forge polling and periodic plan triggers ([#70](https://github.com/mikomiel/deploy-guard/issues/70)) ([1e59edf](https://github.com/mikomiel/deploy-guard/commit/1e59edfa904319369728a7baf735d5109140a162))
* **daemon,delivery,metrics:** add partial non-latching, delivery-status.v1, and Prometheus metrics ([#53](https://github.com/mikomiel/deploy-guard/issues/53)) ([9359519](https://github.com/mikomiel/deploy-guard/commit/9359519a4f868d521efa7ff92be490f9754f8481))
* **daemon,synthetic:** resolve configured targets, observe via exec driver, and add synthetic driver ([#68](https://github.com/mikomiel/deploy-guard/issues/68)) ([e7469e6](https://github.com/mikomiel/deploy-guard/commit/e7469e6a9faa2c9158eac4d97c3f09ce76f0d6ed))
* **daemon:** add epoch-guarded single-loop coordinator and reconciler ([#52](https://github.com/mikomiel/deploy-guard/issues/52)) ([4291844](https://github.com/mikomiel/deploy-guard/commit/42918445a7540312c2dbe1def1d90e5a1c870c10))
* **docs,daemon,store,api:** add daemon quickstart, E2E shadow/mTLS test, and [#76](https://github.com/mikomiel/deploy-guard/issues/76) hardening ([#80](https://github.com/mikomiel/deploy-guard/issues/80)) ([34bfa59](https://github.com/mikomiel/deploy-guard/commit/34bfa59aeeac57963c5b1b0a73a5352ad1dc0d58))
* **driver:** add deploy-guard-driver.v1 protocol, stage ordering and exec runner ([#20](https://github.com/mikomiel/deploy-guard/issues/20)) ([77cd061](https://github.com/mikomiel/deploy-guard/commit/77cd061b4b4ac651cb143666a9f4fdb95a23c430))
* **forge:** add read-only Forgejo and GitHub adapters for branch head, commits and CI verdicts ([#28](https://github.com/mikomiel/deploy-guard/issues/28)) ([0c23efe](https://github.com/mikomiel/deploy-guard/commit/0c23efee815cb27e5f6dc1db2107d2db769eed57))
* **policy:** add multi-repo settle, delivery windows, green-ancestor fallback and override guards ([#26](https://github.com/mikomiel/deploy-guard/issues/26)) ([88ba7f7](https://github.com/mikomiel/deploy-guard/commit/88ba7f7c7d0b273231fa5801af04fd6f9c063b39))
* **scope:** add detached per-scope supervisor with flock liveness and bounded logs ([#33](https://github.com/mikomiel/deploy-guard/issues/33)) ([b7d225e](https://github.com/mikomiel/deploy-guard/commit/b7d225e56d9977e8f944ef5786dfb0ee78092f42))
* **scope:** add systemd transient service backend with ownership verification ([#37](https://github.com/mikomiel/deploy-guard/issues/37)) ([6398fa8](https://github.com/mikomiel/deploy-guard/commit/6398fa8af5e3bdc7fa65b33ff44d7fb140daa12d))
* **secrets,forge,driver:** add secret/mTLS reloading and proxy/env isolation ([#64](https://github.com/mikomiel/deploy-guard/issues/64)) ([bf29588](https://github.com/mikomiel/deploy-guard/commit/bf29588555b03e94703a34e51d12b7dd837db34b))
* **store,wal:** add ListActive, deploy_ref tracking and atomic failed-deploy latch ([#41](https://github.com/mikomiel/deploy-guard/issues/41)) ([a5770b0](https://github.com/mikomiel/deploy-guard/commit/a5770b0d60a3bb62716ce97738fe6e5fd9ed2779))
* **store:** add atomic claim, reservations and WAL-guarded lifecycle transitions ([#23](https://github.com/mikomiel/deploy-guard/issues/23)) ([e665324](https://github.com/mikomiel/deploy-guard/commit/e665324cbfd9c14ea0bff96590317d870e48f14c))
* **store:** add SQLite/PostgreSQL schema, packaging updates and core queue store ([#19](https://github.com/mikomiel/deploy-guard/issues/19)) ([377c966](https://github.com/mikomiel/deploy-guard/commit/377c966dcbefc051c49bb82181fe28a1c56ab481))
* **store:** add two-pass WAL-wins reconcile for SQLite and PostgreSQL ([#25](https://github.com/mikomiel/deploy-guard/issues/25)) ([1e6c192](https://github.com/mikomiel/deploy-guard/commit/1e6c1925ece682605163661ecc898d9d60e7a72e))
* **wal,store,daemon:** journal rollback holds and fail closed on nil-WAL clears ([#65](https://github.com/mikomiel/deploy-guard/issues/65)) ([fd9765f](https://github.com/mikomiel/deploy-guard/commit/fd9765f913dea590d1ea930273e54ad46d8e7dc2))
* **wal,store:** persist and replay pre-claim queue mutations ([#51](https://github.com/mikomiel/deploy-guard/issues/51)) ([5019711](https://github.com/mikomiel/deploy-guard/commit/50197111da5532f2c6b876f6199fcdf17dccbdbf))
* **wal,store:** persist request and caller metadata for failover synthesis ([#46](https://github.com/mikomiel/deploy-guard/issues/46)) ([7e4f87f](https://github.com/mikomiel/deploy-guard/commit/7e4f87fbc2b14614cf12f109d4995fb39903dcc5))
* **wal:** add fail-closed WAL-wins reconciliation planner ([#17](https://github.com/mikomiel/deploy-guard/issues/17)) ([fb40393](https://github.com/mikomiel/deploy-guard/commit/fb40393b63dd862ebfb886795d34ef8d68dfff2f))


### Bug Fixes

* **api,config,daemon,cmd:** harden agent projections and client/listen checks ([#82](https://github.com/mikomiel/deploy-guard/issues/82)) ([28d8fa6](https://github.com/mikomiel/deploy-guard/commit/28d8fa6836e16cfa74066cdfc8f7cfd3b2f3e3c8))
* **ci:** fall back to legacy workflow and guard merge/advance conditions ([#75](https://github.com/mikomiel/deploy-guard/issues/75)) ([2b12e96](https://github.com/mikomiel/deploy-guard/commit/2b12e96c00210cdb268053a6bd5f2e2e1b8f9685))
* **daemon:** do not latch deploy ref on refusal or invalid_request ([#63](https://github.com/mikomiel/deploy-guard/issues/63)) ([cd5e991](https://github.com/mikomiel/deploy-guard/commit/cd5e9910f52bb67e2a076902a8dbed41f6b1d587))
* **store,daemon:** fix decision seq floor, pruning, and plan outcomes ([#77](https://github.com/mikomiel/deploy-guard/issues/77)) ([8b46f8e](https://github.com/mikomiel/deploy-guard/commit/8b46f8ea4d5f7486e7c410d0d851b9dd7e96ade2))
* **wal,store,daemon:** persist settle origins in bounded WAL sidecar ([#81](https://github.com/mikomiel/deploy-guard/issues/81)) ([f3d163a](https://github.com/mikomiel/deploy-guard/commit/f3d163ab7e42f8e87c66614dd02a3f7e5a9f390d))

## 0.1.0 (2026-12-30)


### Features

* **cli:** add version --short and runtime metadata to doctor ([#11](https://github.com/mikomiel/deploy-guard/issues/11)) ([8cdc8c6](https://github.com/mikomiel/deploy-guard/commit/8cdc8c611db188f1ec2688dfdb4fc08deb942a4b))
* **contract:** add request lifecycle, outcomes, verdicts and canonical resources ([#14](https://github.com/mikomiel/deploy-guard/issues/14)) ([b7cbc76](https://github.com/mikomiel/deploy-guard/commit/b7cbc768af7ad97cffd0528650f8f37d93e1bd38))
* **wal:** add checksummed append-only JSONL crash-recovery WAL ([#15](https://github.com/mikomiel/deploy-guard/issues/15)) ([cd4b642](https://github.com/mikomiel/deploy-guard/commit/cd4b642d9a3102a09a871f925b775ca9e933ed10))

## Changelog

Release history is maintained by Release Please.
