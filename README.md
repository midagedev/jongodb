# jongodb

[![Maven Central](https://img.shields.io/maven-central/v/io.github.midagedev/jongodb?label=maven%20central)](https://central.sonatype.com/artifact/io.github.midagedev/jongodb)
[![npm](https://img.shields.io/npm/v/%40jongodb%2Fmemory-server?label=%40jongodb%2Fmemory-server)](https://www.npmjs.com/package/@jongodb/memory-server)
[![CI Test Suite](https://github.com/midagedev/jongodb/actions/workflows/ci-test-suite.yml/badge.svg?branch=main)](https://github.com/midagedev/jongodb/actions/workflows/ci-test-suite.yml)
[![Official Suite](https://github.com/midagedev/jongodb/actions/workflows/official-suite-sharded.yml/badge.svg?branch=main)](https://github.com/midagedev/jongodb/actions/workflows/official-suite-sharded.yml)
[![Java 17+](https://img.shields.io/badge/java-17%2B-blue)](#quick-start)
[![License](https://img.shields.io/github/license/midagedev/jongodb)](LICENSE)

In-memory MongoDB-compatible backend for fast Spring integration tests.

`jongodb` is designed for the fast path in local development and routine CI:
- use `jongodb` as the default test backend for common Spring Data MongoDB paths
- keep Testcontainers or real `mongod` as the high-fidelity fallback profile

It targets fast, deterministic Spring Boot test execution without Docker/container bootstrap.
It supports both in-process test bootstrap and standalone TCP launcher mode.
It is not a production MongoDB replacement.

Measured against `mongo:7.0` on Testcontainers with the same test code ([details](#jongodb-vs-mongodb-testcontainers-measured)):

| | `jongodb` | MongoDB Testcontainers |
| --- | ---: | ---: |
| Empty database ready for the first command | 0.20-0.34 s | 1.8-2.0 s |
| Peak memory to get there (test JVM + containers) | 95-104 MiB | 401-410 MiB |
| 40-test Spring Boot suite, one test JVM | 2.1-3.6 s | 4.0-5.2 s |
| Peak memory for that suite (test JVM + containers) | 306-327 MiB | 481-553 MiB |
| Needs Docker | No | Yes |

Ranges span a macOS laptop and a GitHub-hosted Linux runner, measured with `jongodb` 0.1.14. On large collections `jongodb` is slower than `mongod` for reads that cannot use `_id` or a unique key; see the measurements for where.

[Quick Start](#quick-start) · [Why](#why-jongodb) · [Measurements](#jongodb-vs-mongodb-testcontainers-measured) · [When to use real MongoDB](#when-real-mongodb-is-the-right-backend) · [Compatibility](#compatibility-snapshot) · [Docs](#documentation)

## Quick Start

Add one test dependency:

```kotlin
dependencies {
    testImplementation("io.github.midagedev:jongodb:0.1.13")
}
```

```xml
<dependency>
  <groupId>io.github.midagedev</groupId>
  <artifactId>jongodb</artifactId>
  <version>0.1.13</version>
  <scope>test</scope>
</dependency>
```

Annotate a Spring Boot test:

```java
@SpringBootTest
@JongodbMongoTest
class MyIntegrationTest {
}
```

Run your tests as usual. No Docker, no image pull, no extra process: the backend starts inside the test JVM and `spring.data.mongodb.uri` points at it. Requires Java 17+.

Already on Testcontainers? The change is the property source:

```diff
-@Container
-static MongoDBContainer mongo = new MongoDBContainer("mongo:7");
-
 @DynamicPropertySource
 static void mongoProps(DynamicPropertyRegistry registry) {
-  registry.add("spring.data.mongodb.uri", mongo::getReplicaSetUrl);
+  JongodbMongoDynamicPropertySupport.register(registry);
 }
```

<details>
<summary><b>Other ways to wire it</b></summary>

Initializer style:

```java
@SpringBootTest
@ContextConfiguration(initializers = JongodbMongoInitializer.class)
class MyIntegrationTest {
}
```

Dynamic property style:

```java
@SpringBootTest
class MyIntegrationTest {
  @DynamicPropertySource
  static void mongoProps(DynamicPropertyRegistry registry) {
    JongodbMongoDynamicPropertySupport.register(registry);
  }
}
```

Shared server across contexts, fast reset between tests, and database naming are covered in `docs/SPRING_TESTING.md`.

</details>

## Why jongodb

Container-based integration tests are useful for production fidelity, but they are slower to start and more environment-sensitive during day-to-day development. `jongodb` makes a different tradeoff for the tests you run all the time:
- **nothing to start**: no Docker daemon, image, network, or port state to go wrong, locally or in CI
- **fast feedback**: the backend is ready in a fraction of a second, so a single test run from the IDE is not dominated by setup
- **ordinary Spring wiring**: one annotation, an initializer, or `@DynamicPropertySource`; your repositories, `MongoTemplate`, and transactions run unchanged
- **honest boundaries**: unsupported operations fail explicitly (`NotImplemented`, `UnsupportedFeature`) instead of silently behaving differently, and the supported surface is documented in `docs/COMPATIBILITY.md`
- **a real `mongodb://` endpoint**: the standalone launcher serves tools and non-JVM test runners

It fits best for CRUD-heavy service tests, repository and template behaviour, and transaction flows inside one test JVM.

The recommended setup is two lanes rather than one tool for every test:
- default lane: `jongodb` for common CRUD, repository/template, and single-process transaction flows
- fallback lane: Testcontainers or real `mongod` for unsupported features and deployment-level behavior

This keeps the common suite fast without pretending partial compatibility is full parity.

## jongodb vs MongoDB Testcontainers, Measured

The same Spring Boot test code (40 tests, 6 classes, one application context) was run against `jongodb` 0.1.14 and against `mongo:7.0` started by Testcontainers, on a GitHub-hosted Linux runner and on a macOS laptop. Every number below was measured; none is estimated. The text quotes the Linux runner, which was otherwise idle; macOS values are in parentheses.

What the measurements show:
- **Starting the backend is where the difference is.** An empty `jongodb` answers its first `ping` in 0.34 s (0.20 s) and needs about 100 MiB in total. A `mongod` container takes 1.97 s (1.79 s) and about 410 MiB at peak (test JVM plus container), and needs a Docker engine and a 267-287 MiB image.
- **The suite finishes 1.6-1.9 s sooner per test JVM** (3.63 s vs 5.19 s on Linux, 2.15 s vs 4.00 s on macOS). That gap is roughly the backend start, so it is a fixed saving per JVM, not a multiplier on a long suite.
- **Memory moves into the test JVM and shrinks overall.** With `jongodb` the test JVM itself is larger (11 MiB more live heap after the suite; 30 MiB more peak RSS on Linux, 69 MiB on macOS), but the 241-254 MiB `mongod` container and the Ryuk sidecar are gone, so total peak memory is 327 MiB vs 553 MiB on Linux and 306 MiB vs 481 MiB on macOS.
- **Writes and `_id` lookups stay fast as the collection grows; other reads do not.** At 20,000 documents `insertOne`, `updateOne` and `deleteOne` are 4.0-9.2x faster (5.2-13.9x) and `find` by `_id` is 1.8x faster (3.3x), because `_id` and unique keys are looked up in hash maps. Every other read scans the collection: `find` on a non-unique indexed field is 4.6x slower (4.4x) and an unindexed `find` with a sort is 1.5x slower (2.1x). The aggregation, which makes `mongod` scan too, is 1.9x faster (1.2x). At 1,000 documents only those two reads are slower than `mongod` on Linux (1.2-1.4x); on macOS, where Docker runs in a VM, every operation is faster.

### Cost of bringing the backend up

Fresh JVM per sample, image already pulled. Start the backend, open a driver connection, get the first `ping` reply.

| | `jongodb` (macOS) | Testcontainers (macOS) | `jongodb` (Linux) | Testcontainers (Linux) |
| --- | ---: | ---: | ---: | ---: |
| Backend start to first `ping` reply | **196 ms** | 1.79 s | **344 ms** | 1.97 s |
| Test JVM CPU time | 0.53 s | 1.34 s | 0.98 s | 2.39 s |
| `mongod` container CPU time | none | 0.97 s | none | 1.08 s |
| Test JVM peak RSS | 104 MiB | 151 MiB | 95 MiB | 161 MiB |
| Heap retained by the started backend | 5 MiB | 10 MiB | 5 MiB | 9 MiB |
| `mongod` container memory, peak while starting | none | 247 MiB | none | 246 MiB |
| `mongod` container memory, idle after start | none | 84 MiB | none | 85 MiB |
| Ryuk sidecar container memory | none | 3 MiB | none | 3 MiB |
| **Total peak memory for an empty database** | **104 MiB** | 401 MiB | **95 MiB** | 410 MiB |
| Containers started | 0 | 2 | 0 | 2 |

### Running the suite

One test JVM runs all 40 tests (CRUD, derived queries, `MongoTemplate` updates, aggregation, unique indexes, multi-collection transactions, a 2,000-document bulk load). Timed from JVM start to exit; build-tool time is excluded.

| | `jongodb` (macOS) | Testcontainers (macOS) | `jongodb` (Linux) | Testcontainers (Linux) |
| --- | ---: | ---: | ---: | ---: |
| Suite wall time | **2.15 s** | 4.00 s | **3.63 s** | 5.19 s |
| Test JVM CPU time | 4.60 s | 5.21 s | 10.40 s | 10.60 s |
| `mongod` container CPU time | none | 1.09 s | none | 1.47 s |
| Test JVM peak RSS | 306 MiB | 237 MiB | 327 MiB | 297 MiB |
| Test JVM heap after a final GC | 37 MiB | 26 MiB | 37 MiB | 26 MiB |
| `mongod` container memory peak | none | 241 MiB | none | 254 MiB |
| **Total peak memory (JVM + containers)** | **306 MiB** | 481 MiB | **327 MiB** | 553 MiB |

<details>
<summary><b>The same suite in 4 test JVMs at once</b></summary>

The same suite in 4 JVMs at once, as with Gradle `maxParallelForks = 4`. Each Testcontainers JVM starts its own `mongod` and Ryuk:

| | `jongodb` (macOS) | Testcontainers (macOS) | `jongodb` (Linux) | Testcontainers (Linux) |
| --- | ---: | ---: | ---: | ---: |
| All 4 JVMs finished | **3.77 s** | 5.74 s | **13.25 s** | 15.80 s |
| Test JVM peak RSS, summed | 1356 MiB | 1280 MiB | 1265 MiB | 1184 MiB |
| `mongod` container memory peak, summed | none | 993 MiB | none | 1020 MiB |
| **Total peak memory (JVMs + containers)** | **1356 MiB** | 2285 MiB | **1265 MiB** | 2215 MiB |
| Containers started | 0 | 8 | 0 | 8 |

</details>

### Where the data lives

`jongodb` keeps documents on the test JVM heap, so fixture size counts against `-Xmx`. Loading 20,000 order documents added 64 MiB of heap with `jongodb` and 28 MiB of container memory with `mongod`, on both machines. The whole 40-test suite, which inserts about 5,700 documents in total and deletes them between tests, left 11 MiB more live heap than the Testcontainers run.

<details>
<summary><b>Single-operation latency (p50 / p95)</b></summary>

Official sync driver, one thread, 300 warm-up and 1,000 measured calls per operation, median of 5 JVM forks.

**1,000 documents in the collection (a large test fixture)**, p50 / p95:

| Operation | jongodb, macOS | mongod, macOS | jongodb, Linux | mongod, Linux |
| --- | ---: | ---: | ---: | ---: |
| `insertOne` | 152 µs / 218 µs | 671 µs / 1.75 ms | 321 µs / 538 µs | 993 µs / 1.82 ms |
| `find` by `_id` | 97 µs / 158 µs | 401 µs / 538 µs | 182 µs / 430 µs | 313 µs / 522 µs |
| `find` by indexed field (not unique) | 342 µs / 493 µs | 475 µs / 607 µs | 484 µs / 715 µs | 353 µs / 537 µs |
| `find` by unindexed field, sort, limit 20 | 818 µs / 1.11 ms | 1.03 ms / 1.21 ms | 1.05 ms / 1.63 ms | 874 µs / 1.04 ms |
| `updateOne` (`$set` + `$inc`) | 62 µs / 103 µs | 971 µs / 2.10 ms | 112 µs / 253 µs | 994 µs / 1.17 ms |
| `aggregate` (`$match`, `$group`, `$sort`, `$limit`) | 240 µs / 421 µs | 1.00 ms / 1.40 ms | 557 µs / 949 µs | 1.13 ms / 1.46 ms |
| `deleteOne` | 50 µs / 82 µs | 674 µs / 1.74 ms | 65 µs / 132 µs | 994 µs / 1.16 ms |

**20,000 documents in the collection**, p50 / p95:

| Operation | jongodb, macOS | mongod, macOS | jongodb, Linux | mongod, Linux |
| --- | ---: | ---: | ---: | ---: |
| `insertOne` | 134 µs / 197 µs | 693 µs / 1.79 ms | 251 µs / 464 µs | 995 µs / 1.20 ms |
| `find` by `_id` | 120 µs / 190 µs | 398 µs / 518 µs | 171 µs / 435 µs | 308 µs / 497 µs |
| `find` by indexed field (not unique) | 1.92 ms / 2.98 ms | 435 µs / 554 µs | 1.53 ms / 2.10 ms | 332 µs / 501 µs |
| `find` by unindexed field, sort, limit 20 | 9.22 ms / 10.16 ms | 4.50 ms / 5.19 ms | 8.99 ms / 11.45 ms | 5.99 ms / 6.28 ms |
| `updateOne` (`$set` + `$inc`) | 65 µs / 102 µs | 900 µs / 1.93 ms | 108 µs / 239 µs | 995 µs / 1.16 ms |
| `aggregate` (`$match`, `$group`, `$sort`, `$limit`) | 4.76 ms / 6.03 ms | 5.52 ms / 6.59 ms | 3.81 ms / 4.82 ms | 7.08 ms / 7.82 ms |
| `deleteOne` | 91 µs / 131 µs | 691 µs / 1.74 ms | 232 µs / 344 µs | 995 µs / 1.16 ms |

Results for 100 documents are in the recorded runs. `updateOne` and `deleteOne` here select by `_id`. `jongodb` looks up `_id`, and equality or `$in` conditions on another single-field unique index, in hash maps, and checks unique keys on insert the same way, so those operations stay flat as the collection grows. Every other read scans the collection (`explain` reports `COLLSCAN`), including `find` on the non-unique `customerId` index here, so its latency grows with collection size while an indexed `mongod` read stays flat. Linux runner results vary with the hardware GitHub assigns. Two more runs of the same code the same day disagree with these numbers by a few percent on most rows, but not everywhere. A run on the same Intel CPU measured 13.54 ms instead of 8.99 ms for the unindexed `find` with a sort at 20,000 documents. Runs on AMD EPYC runners (9V74 and 7763) took 11-18% and 46-55% longer on both backends for startup, the suite and the 4-JVM run. On those runners the same `find` was 1.7-2.1x slower than `mongod`, not 1.5x, and the non-unique indexed `find` was 4.7-5.7x slower instead of 4.6x. Write speedups were smaller there (`updateOne` 3.9-5.3x faster at 20,000 documents instead of 9.2x). At 1,000 documents the unindexed `find` was even with `mongod` instead of 1.2x slower. No operation that is faster here was slower there.

</details>

### What each one needs

| | `jongodb` | MongoDB Testcontainers |
| --- | --- | --- |
| Docker engine | Not needed | Required (a Linux VM on macOS and Windows) |
| On disk | 703 KiB jar + 515 KiB `org.mongodb:bson` | 267-287 MiB `mongo:7.0` image (1.1-1.2 GB unpacked) + 22 MiB of Testcontainers client jars |
| Network | None after dependency resolution | Image pull on a cold machine: 4.6 s on the GitHub runner |
| Processes per test JVM | 0 extra | 2 containers (`mongod`, Ryuk) |
| Feature fidelity vs real MongoDB | Partial by design | Full |
| Determinism | High for supported feature paths | Good, but depends on container/runtime environment |

<details>
<summary><b>How it was measured, and how to reproduce it</b></summary>

| | macOS laptop | GitHub-hosted Linux runner |
| --- | --- | --- |
| CPU / RAM | Apple M4 Pro, 14 logical CPUs, 48 GiB | Intel Xeon 6975P-C, 4 vCPUs, 15 GiB |
| OS | macOS 27.2.1 (arm64) | Ubuntu 26.04.1 LTS (x86_64) |
| JDK | Temurin 21.0.8 | Temurin 21.0.13 |
| Docker | 29.5.2 in a Linux VM (8 CPUs, 31.3 GiB) | 29.4.2, native |
| MongoDB | `mongo:7.0` (server 7.0.37) | `mongo:7.0` (server 7.0.50) |
| Host CPU busy before each round, benchmark idle | median 38%, max 50% (other applications running) | median under 1%, max 26% |
| Date | 2026-12-17 | 2026-12-17 |

Both: `jongodb` 0.1.14 (the `v0.1.14` tag plus benchmark-script commits; each recorded run names its commit), Spring Boot 3.5.16, Spring Data MongoDB 4.5.13, MongoDB sync driver 5.5.2, Testcontainers 1.21.4, test JVM with `-Xmx512m`.

- Every sample is a separate `java` process. Wall time is taken around the process; peak RSS and CPU time come from `wait4` for that process.
- Container memory is the cgroup v2 `memory.current` / `memory.peak` of the `mongod` container, which includes page cache. The Ryuk figure is from `docker stats`.
- Medians: 15 startup samples, 11 suite runs, 5 resource runs, 5 parallel rounds per backend, after one discarded warm-up round. Backends alternate order every round.
- Both sides use their favourable setup: one shared Spring context, one backend per JVM (singleton container).
- The macOS laptop was running other applications. Before every round, with no benchmark JVM running, the harness sampled how busy the CPUs were, and a round waited while that was above 50%. The Linux runner was otherwise idle, but it is shared hardware. Read differences under about 10% as noise.

Reproduce:

```bash
cd benchmarks/spring-mongo-comparison
python3 run.py                      # both backends, about 15-25 minutes
python3 run.py --backends jongodb   # no Docker needed
```

Method details, the test suite, and what is deliberately not measured: `benchmarks/spring-mongo-comparison/README.md`. Recorded runs: `benchmarks/spring-mongo-comparison/results/`. The Linux run is produced by `.github/workflows/spring-mongo-benchmark.yml`.

</details>

<details>
<summary><b>A field data point from a production monorepo</b></summary>

One production Spring Boot monorepo that adopted `jongodb` recorded its own numbers in February 2026 (Gradle `test` task wall time with a warm daemon; hardware not recorded):
- 67 s before, 15 s after, for about 1,250 tests, in the change that removed Testcontainers (MongoDB and Redis) in favour of `jongodb` and an in-memory Redis mock
- that same change also rewrote most Spring integration tests as plain unit tests, so the 52 s cannot be attributed to `jongodb` alone
- the suite then settled at about 1,170 unit tests plus 19 integration tests sharing one Spring context on `jongodb`: about 19 s warm, 34 s cold (no Gradle daemon), with no Docker

This is an uncontrolled before/after from one team, quoted as recorded. The controlled numbers are the tables above.

</details>

## When Real MongoDB Is the Right Backend

Keep Testcontainers or a real `mongod` for tests where:
- the collection is large (thousands of documents and up) or the test asserts on query plans, index usage, or performance
- the feature is outside the supported subset: unsupported query, aggregation, or update operators, full collation or TTL semantics, text and geospatial queries, authentication
- the behaviour depends on a real deployment: multi-node replica sets, elections, replication lag, sharding, retry behaviour under real network faults
- the test exists to prove parity with the MongoDB version you run in production (`jongodb` reports itself as `8.0.0-jongodb`; it does not track server releases)
- a result that differs from real MongoDB would be expensive to miss; `jongodb` rejects unsupported operations explicitly, but supported paths can still differ in ordering, error text, or edge cases

Everything else, the common CRUD, query, aggregation, and transaction paths of a Spring Data MongoDB application, is what `jongodb` is for.

## Compatibility Snapshot

This project targets integration-test compatibility for common Spring data paths, not full MongoDB parity.

| Area | Current level | Notes |
| --- | --- | --- |
| Command surface | 45 command names | Mix of `Supported` and `Partial`; per-command status in `docs/COMPATIBILITY.md` |
| Query language | Core comparison/logical/array/regex + partial `$expr` (including `$add` subset) | Advanced parity incomplete |
| Aggregation | Core, join, bucket, `$densify`/`$fill`, `$setWindowFields`, `$graphLookup`, and `$merge`/`$out` stages, analytics accumulators, and command-level `let` | Full operator coverage not implemented |
| Update operators | `$set`, `$setOnInsert`, `$inc`, `$mul`, `$min`, `$max`, `$unset`, `$rename`, `$currentDate`, `$addToSet`, `$push`, `$pull`, `$pullAll`, `$pop`, `$bit` | Every operator except `$rename` takes `$`, `$[]`, and `$[identifier]` (`arrayFilters`) paths; plus an aggregation-pipeline update subset |
| Change streams | `$changeStream` on a collection, a database, or the cluster | Resume tokens, `fullDocument: updateLookup`, bounded in-memory journal |
| Transactions | Single-process session/transaction flow | All-or-nothing commit with `WriteConflict` on overlapping writes + snapshot reads (`find`/`aggregate`/`countDocuments`) + deterministic retry labels/contracts |
| Deployment profile | Standalone + single-node replica-set semantic profile | Replica-set profile exposes primary-only handshake/URI semantics for driver compatibility |
| Wire protocol | `OP_MSG` + `OP_QUERY` | In-process ingress and standalone TCP launcher mode, with OP_QUERY namespace-based `$db` fallback |

Support manifest summary:
- `Supported`: 7
- `Partial`: 7
- `Unsupported`: 0

Latest release: `0.1.13` (Maven Central), see `CHANGELOG.md`.

Last recorded release-candidate certification evidence, for `v0.1.9` (2026-05-09; commit `b44be73`). The same workflows keep running against `main`; the badges at the top show their current state:
- Official Suite Sharded: run `25603109902` (`total=1292`, `mismatch=0`, `error=0`, strict gate)
- R3 Failure Ledger: run `25603109886` (`failureCount=0`)
- Complex Query Certification: run `25603109905` (`packVersion=complex-query-pack-v3`, `mismatchCount=0`, `unsupportedByPolicyCount=0`)
- R3 External Canary: run `25603109900` (`projectCount=3`, `canaryFail=0`, `rollbackSuccess=3`)

Details:
- `docs/SUPPORT_MATRIX.md`
- `docs/COMPATIBILITY.md`

## Implemented Command Handlers

- `hello`, `isMaster`, `ping`, `buildInfo`, `getParameter`
- `insert`, `find`, `distinct`, `aggregate`, `getMore`, `killCursors`
- `create`, `createIndexes`, `listIndexes`, `dropIndexes`, `listCollections`, `listDatabases`, `renameCollection`, `collMod`, `drop`, `dropDatabase`; views, capped collections, and default collations
- `update`, `delete`, `bulkWrite`
- `findAndModify`, `count`, `countDocuments`, `replaceOne`, `findOneAndUpdate`, `findOneAndReplace`
- `commitTransaction`, `abortTransaction`, `endSessions`, `killSessions`, `killAllSessions`, `refreshSessions`
- `dbStats`, `collStats`, `explain`, `serverStatus`, `hostInfo`, `connectionStatus`, `replSetGetStatus`, `killOp`
- `jongodbState` (named snapshots and `mongodump`-layout export/import; jongodb-specific)

## Known Limitations

- partial query and aggregation parity
- indexes enforce constraints (unique, sparse, partial, TTL), but only an equality or `$in` condition on `_id` or another single-field unique index is looked up directly; every other read is a collection scan, so its time grows with collection size (see the 20,000-document row in the measurements above)
- collation and TTL runtime semantics are subset-only, not full server parity
- update operators outside the set listed in `docs/COMPATIBILITY.md` are rejected
- no multi-node replica-set or sharded topology semantics
- data lives on the test JVM heap; there is no storage engine (state can be exported and reloaded as a snapshot) and no authentication

Unsupported branches are standardized progressively as:
- `codeName=NotImplemented`
- `errorLabels=["UnsupportedFeature"]`

## Transaction Contract (Current)

Supported in current scope:
- single transaction-manager flow with one or multiple MongoTemplate/Repository paths
- transactional commit/abort lifecycle (`startTransaction` / `commitTransaction` / `abortTransaction`)
- transaction-scoped snapshot reads for `find`, `aggregate`, and `countDocuments`
- out-of-transaction writes in different namespaces are preserved at commit
- out-of-transaction writes in same namespace with different `_id` are preserved at commit

Deterministic conflict policy:
- a commit applies all of its changes or none
- if another write changed a document the transaction also changed, or took a unique key the transaction writes, the commit fails with `WriteConflict` (112) and the `TransientTransactionError` label, so `withTransaction` and Spring's retry run it again

Out of scope:
- distributed transaction semantics
- multi-node replica-set deployment behavior (elections/lag/step-down)
- advanced retry semantics across real process/network faults

## Standalone TCP Launcher

`jongodb` can run as a standalone TCP process and expose a standard `mongodb://` URI.

For detailed launcher usage (Java/binary runtime selection and framework examples), see:
- `packages/memory-server/README.md`

## Node Adapter

Node adapter package: `@jongodb/memory-server` (source under `packages/memory-server`).

Current state:
- framework-agnostic runtime helper (`./runtime`)
- launcher modes: `auto` / `binary` / `java`
- standalone launcher process management
- optional single-node replica-set semantic profile (`topologyProfile=singleNodeReplicaSet`)
- platform binary package targets: darwin-arm64, linux-x64-gnu, win32-x64
- Jest/Vitest/Nest-Jest helpers
- CI release workflow: `.github/workflows/npm-node-release.yml`

Node runtime note:
- default `auto` mode: binary first, then Java classpath fallback
- Java runtime requires `classpath` option or `JONGODB_CLASSPATH`
- detailed usage/examples: `packages/memory-server/README.md`
- migration guide from `mongodb-memory-server`: `docs/NODE_MIGRATION_FROM_MONGODB_MEMORY_SERVER.md`

## Documentation

- Usage: `docs/USAGE.md`
- Spring integration: `docs/SPRING_TESTING.md`
- Benchmark against MongoDB Testcontainers: `benchmarks/spring-mongo-comparison/README.md`
- Fixture manifest: `docs/FIXTURE_MANIFEST.md`
- Fixture playbook: `docs/FIXTURE_PLAYBOOK.md`
- Compatibility boundary: `docs/COMPATIBILITY.md`
- Complex-query certification: `docs/COMPLEX_QUERY_CERTIFICATION.md`
- Support matrix: `docs/SUPPORT_MATRIX.md`
- Compatibility scorecard: `docs/COMPATIBILITY_SCORECARD.md`
- Release checklist: `docs/RELEASE_CHECKLIST.md`
- Roadmap: `docs/ROADMAP.md`
- Changelog: `CHANGELOG.md`
- Contributing: `CONTRIBUTING.md`
- Research notes: `docs/research/README.md`

## Release Process (Maintainers)

1. Push tag `vX.Y.Z`.
2. Ensure CI test gates are green (`CI Test Suite` and compatibility workflows as needed).
3. GitHub Actions workflow `.github/workflows/maven-central-release.yml` publishes to Maven Central.
4. Workflow creates GitHub Release notes.

Required secrets:
- `MAVEN_CENTRAL_USERNAME`
- `MAVEN_CENTRAL_PASSWORD`
- `GPG_PUBLIC_KEY`
- `GPG_SECRET_KEY`
- `GPG_PASSPHRASE`
