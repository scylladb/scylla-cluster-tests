# Background

NDBench (Netflix's pluggable cloud benchmark) was supported as a stress tool but no pipeline or active test-case used it.
The only configs were already quarantined, so it was removed.

Goal of this document is to document the pieces of the feature that were removed so they can be revisited if needed.

### Stress thread (`sdcm/ndbench_thread.py`)

- `NdBenchStressThread(DockerBasedStressThread)` — ran NDBench in a docker container on each loader (image param `stress_image.ndbench`).
  Stripped the leading `ndbench` from the stress command, split the remaining `;`-separated `key=value` settings,
  and appended `cass.username` / `cass.password` when the DB had auth enabled.
- `NdBenchStressEventsPublisher(FileFollowerThread)` — followed the loader log and published `NdBenchErrorEvent`s from regex matches.
- `NdBenchStatsPublisher(FileFollowerThread)` — parsed the periodic `Read avg ... Read RPS ... Write avg ... Write RPS ...` log line
  and exported it as the `sct_ndbench_read_gauge` / `sct_ndbench_write_gauge` Prometheus gauges (labels `instance`, `loader_idx`, `type`).

### Events (`sdcm/sct_events/loaders.py`)

- `NdBenchStressEvent` — `start`/`finish` NORMAL, `error` ERROR, `failure` CRITICAL.
- `NdBenchErrorEvent` — log events `Error` (regex `ERROR`, ERROR) and `Failure` (regex `FAILURE|FAILED`, CRITICAL).
- Matching severity entries in `defaults/severities.yaml`.

### Tester wiring

- `ClusterTester.run_ndbench_thread()` and the `stress_cmd.startswith("ndbench")` dispatch in `run_stress_thread()` in `sdcm/tester.py`.
- `stress_cmd` command format: `ndbench cli.clientName=CassJavaDriverGeneric ; numKeys=... ; numValues=... ; dataSize=... ; cass.colsPerRow=... ; readEnabled=true ; numReaders=... ; numWriters=... ; cass.writeConsistencyLevel=LOCAL_QUORUM ; generateChecksum=true ; writeRateLimit=... ; readRateLimit=...`

### Docker image

- `docker/ndbench/Dockerfile` — multi-stage `openjdk:8` build of Netflix/ndbench tag `0.5.1` with gradle.
- `defaults/docker_images/ndbench/values_ndbench.yaml` — pinned `scylladb/hydra-loaders:ndbench-jdk8-20210720`.

### Test configs and pipelines

- `test-cases/quarantined/longevity-ndbench-12-nodes-multidc-4h.yaml` — 2 regions x 6 nodes, 4 rack/region-aware loaders, LOCAL_QUORUM, internode TLS and compression, no nemesis.
- `test-cases/quarantined/longevity-ndbench-192-nodes-multidc-4h.yaml` — large counterpart.
- `jenkins-pipelines/oss/longevity/longevity-ndbench-{12,192}-nodes-multidc-4h.jenkinsfile`
- Earlier `test-cases/longevity/longevity-ndbench-100gb-4h.yaml`.

### Unit tests

- `unit_tests/integration/test_ndbench_thread.py`

### Re-implementation notes

Removal commit: `e64f0e980` (`refactor(ndbench): remove unused ndbench stress tool`); `git show e64f0e980^:<path>` recovers any file above.
To bring it back, restore the thread, events, severities, docker image values and tester dispatch, then add `ndbench` back to the stress-tool taxonomy and the `stress_cmd` docs.
