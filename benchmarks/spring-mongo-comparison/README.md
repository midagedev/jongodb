# jongodb vs MongoDB Testcontainers benchmark

Measures what it costs to back a Spring Boot integration-test suite with `jongodb` versus a real
`mongod` started by Testcontainers: time to bring the backend up, time to run the suite, memory and
CPU on both sides of the JVM boundary, and single-operation latency.

The numbers quoted in the top-level `README.md` come from this module. Recorded runs are in
[`results/`](results).

## Run it

```bash
cd benchmarks/spring-mongo-comparison
python3 run.py            # full run, 15-25 minutes, writes results/latest.{json,md}
python3 run.py --quick    # smoke test with a handful of samples
python3 run.py --backends jongodb   # jongodb only, no Docker needed
```

Requirements: JDK 17+, Gradle 8+ on `PATH` (or `GRADLE=/path/to/gradle`), Python 3.9+, and a running
Docker engine for the Testcontainers side. The script builds `jongodb` from this checkout through a
Gradle composite build, so it always measures the code you have checked out.

The suite also runs the ordinary way:

```bash
gradle test -PbenchBackend=jongodb
gradle test -PbenchBackend=testcontainers
```

The same job runs on a GitHub-hosted Linux runner in
`.github/workflows/spring-mongo-benchmark.yml` (manual dispatch, or any pull request that touches
this directory) and prints its report in the job summary.

## What is compared

| | `jongodb` | `testcontainers` |
| --- | --- | --- |
| Backend | `TcpMongoServer.inMemory()` inside the test JVM | `MongoDBContainer("mongo:7.0")`, single-node replica set |
| Spring wiring | `JongodbMongoDynamicPropertySupport.register(registry)` | `registry.add("spring.data.mongodb.uri", mongo::getReplicaSetUrl)` |
| Lifecycle | one server per JVM | one container per JVM (singleton pattern), reaped by Ryuk |

Everything else is shared: the application under `src/main`, the test classes, the MongoDB sync
driver, the JVM flags (`-Xmx512m`, the Gradle test-worker default). The only backend-specific code is
[`MongoBackend`](src/test/java/org/jongodb/benchmark/harness/MongoBackend.java).

Both configurations are the favourable setup for their backend: all test classes share one Spring
application context, so the backend starts once per JVM.

### The suite

40 tests in 6 classes against a small order-management service (Spring Data repositories,
`MongoTemplate`, `@Transactional`):

| Class | Covers |
| --- | --- |
| `OrderRepositoryCrudTest` | save, read, replace, delete, `findAllById`, existence |
| `OrderQueryTest` | derived queries, `$in`, ranges, dates, arrays, regex prefix, paging, `@Query` on a nested field |
| `OrderUpdateTest` | `$set`, `$inc`, `$push`, `$addToSet`, multi-update, `findAndModify`, upsert with `$setOnInsert` |
| `OrderAggregationTest` | `$match`, `$group` (`$sum`, `$avg`, count), `$unwind`, `$sort`, `$limit`, `$project` |
| `IndexConstraintTest` | declared indexes, unique-key violations on insert and update |
| `CheckoutTransactionTest` | multi-collection transaction commit and rollback through `MongoTransactionManager` |
| `BulkWorkloadTest` | 2,000-document insert and paging, mixed bulk write, 100 single reads, 100 single updates |

All 40 tests pass on both backends; a run with a failing test aborts the benchmark.

## How it is measured

Every sample is a separate `java` process started by `run.py`. Wall time is taken around the process,
peak RSS and CPU time come from `wait4(2)` for that process, so nothing is estimated from inside the
JVM. Backends alternate order every round. Each phase discards one warm-up round first.

| Phase | What runs | Samples per backend |
| --- | --- | --- |
| Startup | `StartupProbe`: start backend, open a driver connection, first `ping` reply | 15 |
| Startup resources | same, plus heap baseline/after and container counters while the empty backend is up | 5 |
| Suite | `SuiteProbe`: the whole suite through the JUnit Platform launcher | 11 |
| Suite resources | same, plus heap after a final GC and container counters | 5 |
| Parallel | 4 `SuiteProbe` JVMs started together | 5 timing, 3 resources |
| Operations | `OperationProbe`: 300 warm-up + 1,000 measured calls per operation, at 100 / 1,000 / 20,000 documents | 5 forks |

`python3 run.py --render results/<run>.json` re-renders the Markdown report of a recorded run.

Reported values are medians. For operation latency each fork computes its own p50 and p95, and the
report takes the median of those across forks.

Memory is reported per location, because the two backends keep it in different places:

- **Test JVM**: peak RSS of the process (`ru_maxrss`, taken from the timing runs), heap peak (sum of
  heap pool peaks), heap used after a forced GC.
- **mongod container**: cgroup v2 `memory.current` and `memory.peak`, CPU from `cpu.stat`
  `usage_usec`, read with `docker exec`.
- **Ryuk sidecar**: `docker stats` for the reaper container Testcontainers starts per session.

Resource sampling costs time (a forced GC, `docker exec`, `docker stats`), so timing runs and resource
runs are separate.

Before every round, while no benchmark JVM is running, `run.py` samples how busy the host's CPUs are
for one second (`top` on macOS, `/proc/stat` on Linux) and records it under `load` in the JSON. The
report's environment table shows the median and maximum, so a run made while something else was
using the machine is visible. The report also records `git describe` for the measured checkout.

## What it does not measure

- **Build tool overhead.** Gradle or Maven startup and compilation are the same for both backends and
  are left out; the timed interval is the test JVM from start to exit.
- **Image download.** Local runs use an image that is already pulled. The CI workflow starts from a
  runner without the image and reports the pull time separately.
- **The Docker engine itself.** On macOS and Windows the engine runs in a Linux VM with a fixed memory
  reservation; that VM is shared with whatever else you run and is not attributed to MongoDB here.
- **Container teardown.** The JVM exits and Ryuk removes the containers afterwards, outside the timed
  interval.
- **Large data sets as a goal.** The 20,000-document row exists to show where a real `mongod` overtakes
  jongodb, not to benchmark production-sized collections.
- **Concurrency inside one JVM.** Operation latency is single-threaded, one connection.
