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
| Empty database ready for the first command | 0.19-0.37 s | 1.7-2.2 s |
| Peak memory to get there (test JVM + containers) | 96-104 MiB | 399-415 MiB |
| 40-test Spring Boot suite, one test JVM | 2.0-3.8 s | 3.9-5.5 s |
| Peak memory for that suite (test JVM + containers) | 338-344 MiB | 479-579 MiB |
| Needs Docker | No | Yes |

Ranges span a macOS laptop and a GitHub-hosted Linux runner. `jongodb` is slower than `mongod` on large collections; see the measurements for where.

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

The same Spring Boot test code (40 tests, 6 classes, one application context) was run against `jongodb` and against `mongo:7.0` started by Testcontainers, on a macOS laptop and on a GitHub-hosted Linux runner. Every number below was measured; none is estimated.

What the measurements show:
- **Starting the backend is where the difference is.** An empty `jongodb` answers its first `ping` in 0.19-0.37 s and needs about 100 MiB in total. A `mongod` container takes 1.7-2.2 s and about 400 MiB at peak (test JVM plus container), and needs a Docker engine and a 267-287 MiB image.
- **The suite finishes 1.7-1.9 s sooner per test JVM** (2.02 s vs 3.88 s on macOS, 3.76 s vs 5.46 s on Linux). That gap is roughly the backend start, so it is a fixed saving per JVM, not a multiplier on a long suite.
- **Memory moves into the test JVM and shrinks overall.** With `jongodb` the test JVM itself is larger (11 MiB more live heap after the suite, 14-109 MiB more peak RSS), but the 241-253 MiB `mongod` container and the Ryuk sidecar are gone, so total peak memory is 344 MiB vs 479 MiB (macOS) and 338 MiB vs 579 MiB (Linux).
- **Single operations are not uniformly faster.** Writes are 2.4-5.8x faster at 1,000 documents. Reads are 1.1-2.2x faster on macOS, where Docker runs in a VM, but 1.2-1.6x slower on Linux with native Docker. At 20,000 documents `jongodb` is 1.4-8.3x slower at everything, because it scans the collection on every read.

### Cost of bringing the backend up

Fresh JVM per sample, image already pulled. Start the backend, open a driver connection, get the first `ping` reply.

| | `jongodb` (macOS) | Testcontainers (macOS) | `jongodb` (Linux) | Testcontainers (Linux) |
| --- | ---: | ---: | ---: | ---: |
| Backend start to first `ping` reply | **191 ms** | 1.71 s | **374 ms** | 2.15 s |
| Test JVM CPU time | 0.52 s | 1.31 s | 1.03 s | 2.40 s |
| `mongod` container CPU time | none | 0.94 s | none | 1.19 s |
| Test JVM peak RSS | 104 MiB | 152 MiB | 96 MiB | 160 MiB |
| Heap retained by the started backend | 4 MiB | 10 MiB | 5 MiB | 9 MiB |
| `mongod` container memory, peak while starting | none | 244 MiB | none | 253 MiB |
| `mongod` container memory, idle after start | none | 79 MiB | none | 85 MiB |
| Ryuk sidecar container memory | none | 3 MiB | none | 3 MiB |
| **Total peak memory for an empty database** | **104 MiB** | 399 MiB | **96 MiB** | 415 MiB |
| Containers started | 0 | 2 | 0 | 2 |

### Running the suite

One test JVM runs all 40 tests (CRUD, derived queries, `MongoTemplate` updates, aggregation, unique indexes, multi-collection transactions, a 2,000-document bulk load). Timed from JVM start to exit; build-tool time is excluded.

| | `jongodb` (macOS) | Testcontainers (macOS) | `jongodb` (Linux) | Testcontainers (Linux) |
| --- | ---: | ---: | ---: | ---: |
| Suite wall time | **2.02 s** | 3.88 s | **3.76 s** | 5.46 s |
| Test JVM CPU time | 4.39 s | 5.23 s | 10.55 s | 10.84 s |
| `mongod` container CPU time | none | 1.11 s | none | 1.50 s |
| Test JVM peak RSS | 344 MiB | 235 MiB | 338 MiB | 324 MiB |
| Test JVM heap after a final GC | 37 MiB | 26 MiB | 37 MiB | 26 MiB |
| `mongod` container memory peak | none | 241 MiB | none | 253 MiB |
| **Total peak memory (JVM + containers)** | **344 MiB** | 479 MiB | **338 MiB** | 579 MiB |

<details>
<summary><b>The same suite in 4 test JVMs at once</b></summary>

The same suite in 4 JVMs at once, as with Gradle `maxParallelForks = 4`. Each Testcontainers JVM starts its own `mongod` and Ryuk:

| | `jongodb` (macOS) | Testcontainers (macOS) | `jongodb` (Linux) | Testcontainers (Linux) |
| --- | ---: | ---: | ---: | ---: |
| All 4 JVMs finished | **3.73 s** | 5.87 s | **14.50 s** | 17.59 s |
| Test JVM peak RSS, summed | 1471 MiB | 1104 MiB | 1303 MiB | 1229 MiB |
| `mongod` container memory peak, summed | none | 976 MiB | none | 1025 MiB |
| **Total peak memory (JVMs + containers)** | **1471 MiB** | 2091 MiB | **1303 MiB** | 2265 MiB |
| Containers started | 0 | 8 | 0 | 8 |

</details>

### Where the data lives

`jongodb` keeps documents on the test JVM heap, so fixture size counts against `-Xmx`. Loading 20,000 order documents added 62 MiB of heap with `jongodb` and 28 MiB of container memory with `mongod`, on both machines. The whole 40-test suite, which inserts about 5,700 documents in total and deletes them between tests, left 11 MiB more live heap than the Testcontainers run.

<details>
<summary><b>Single-operation latency (p50 / p95)</b></summary>

Official sync driver, one thread, 300 warm-up and 1,000 measured calls per operation, median of 5 JVM forks.

**1,000 documents in the collection (a large test fixture)**, p50 / p95:

| Operation | jongodb, macOS | mongod, macOS | jongodb, Linux | mongod, Linux |
| --- | ---: | ---: | ---: | ---: |
| `insertOne` | 218 µs / 337 µs | 716 µs / 1.89 ms | 457 µs / 832 µs | 1.09 ms / 2.08 ms |
| `find` by `_id` | 187 µs / 298 µs | 400 µs / 540 µs | 433 µs / 651 µs | 371 µs / 557 µs |
| `find` by indexed field | 347 µs / 479 µs | 482 µs / 618 µs | 573 µs / 887 µs | 419 µs / 596 µs |
| `find` by unindexed field, sort, limit 20 | 972 µs / 1.21 ms | 1.09 ms / 1.37 ms | 1.40 ms / 2.24 ms | 993 µs / 1.08 ms |
| `updateOne` (`$set` + `$inc`) | 180 µs / 284 µs | 1.05 ms / 2.34 ms | 380 µs / 643 µs | 1.01 ms / 1.71 ms |
| `aggregate` (`$match`, `$group`, `$sort`, `$limit`) | 853 µs / 1.25 ms | 1.03 ms / 1.39 ms | 1.85 ms / 2.58 ms | 1.19 ms / 1.56 ms |
| `deleteOne` | 233 µs / 303 µs | 983 µs / 2.16 ms | 278 µs / 437 µs | 1.00 ms / 1.68 ms |

**20,000 documents in the collection**, p50 / p95:

| Operation | jongodb, macOS | mongod, macOS | jongodb, Linux | mongod, Linux |
| --- | ---: | ---: | ---: | ---: |
| `insertOne` | 1.86 ms / 2.73 ms | 725 µs / 1.79 ms | 1.50 ms / 2.06 ms | 1.05 ms / 2.03 ms |
| `find` by `_id` | 2.95 ms / 3.81 ms | 392 µs / 509 µs | 1.55 ms / 2.29 ms | 380 µs / 551 µs |
| `find` by indexed field | 3.45 ms / 4.34 ms | 417 µs / 521 µs | 1.59 ms / 1.84 ms | 397 µs / 565 µs |
| `find` by unindexed field, sort, limit 20 | 13.30 ms / 15.11 ms | 4.83 ms / 5.43 ms | 25.28 ms / 30.91 ms | 6.47 ms / 6.74 ms |
| `updateOne` (`$set` + `$inc`) | 2.99 ms / 5.03 ms | 1.10 ms / 2.26 ms | 2.28 ms / 3.11 ms | 1.01 ms / 1.71 ms |
| `aggregate` (`$match`, `$group`, `$sort`, `$limit`) | 11.40 ms / 13.04 ms | 5.85 ms / 6.82 ms | 24.88 ms / 30.07 ms | 7.70 ms / 8.65 ms |
| `deleteOne` | 4.34 ms / 6.50 ms | 796 µs / 2.18 ms | 2.61 ms / 3.47 ms | 1.01 ms / 1.69 ms |
Results for 100 documents are in the recorded runs. These runs predate 0.1.14. Apart from equality and `$in` conditions on a unique field, `jongodb` does not use indexes for reads (`explain` reports `COLLSCAN`), so its read latency grows with collection size while an indexed `mongod` read stays flat.

</details>

### What each one needs

| | `jongodb` | MongoDB Testcontainers |
| --- | --- | --- |
| Docker engine | Not needed | Required (a Linux VM on macOS and Windows) |
| On disk | 491 KiB jar + 515 KiB `org.mongodb:bson` | 267-287 MiB `mongo:7.0` image (1.1-1.2 GB unpacked) + 22 MiB of Testcontainers client jars |
| Network | None after dependency resolution | Image pull on a cold machine: 6.1 s on the GitHub runner |
| Processes per test JVM | 0 extra | 2 containers (`mongod`, Ryuk) |
| Feature fidelity vs real MongoDB | Partial by design | Full |
| Determinism | High for supported feature paths | Good, but depends on container/runtime environment |

<details>
<summary><b>How it was measured, and how to reproduce it</b></summary>

| | macOS laptop | GitHub-hosted Linux runner |
| --- | --- | --- |
| CPU / RAM | Apple M4 Pro, 14 logical CPUs, 48 GiB | Intel Xeon 6973P-C, 4 vCPUs, 16 GiB |
| OS | macOS 27.2.1 (arm64) | Ubuntu 26.04.1 LTS (x86_64) |
| JDK | Temurin 21.0.8 | Temurin 21.0.13 |
| Docker | 29.5.2 in a Linux VM (8 CPUs, 31.3 GiB) | 29.4.2, native |
| MongoDB | `mongo:7.0` (server 7.0.37) | `mongo:7.0` (server 7.0.50) |
| Date | 2026-12-17 | 2026-12-16 |

Both: `jongodb` built from `main` after `0.1.13`, Spring Boot 3.5.16, Spring Data MongoDB 4.5.13, MongoDB sync driver 5.5.2, Testcontainers 1.21.4, test JVM with `-Xmx512m`.

- Every sample is a separate `java` process. Wall time is taken around the process; peak RSS and CPU time come from `wait4` for that process.
- Container memory is the cgroup v2 `memory.current` / `memory.peak` of the `mongod` container, which includes page cache. The Ryuk figure is from `docker stats`.
- Medians: 15 startup samples, 11 suite runs, 5 resource runs, 5 parallel rounds per backend, after one discarded warm-up round. Backends alternate order every round.
- Both sides use their favourable setup: one shared Spring context, one backend per JVM (singleton container).
- The macOS machine was running other work during the run (load average around 10 on 14 CPUs); the runner is shared hardware. Read differences under about 10% as noise.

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
