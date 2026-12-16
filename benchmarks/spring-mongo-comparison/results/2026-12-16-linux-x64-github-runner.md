# jongodb vs MongoDB Testcontainers — 2026-12-16

## Environment

| | |
| --- | --- |
| CPU | Intel(R) Xeon(R) 6973P-C (4 logical CPUs) |
| RAM | 16 GiB |
| OS | Ubuntu 26.04.1 LTS (x86_64) |
| JDK | OpenJDK Runtime Environment Temurin-21.0.13.1+2 (build 21.0.13.1+2-LTS) |
| Test JVM flags | `-Xmx512m` |
| jongodb | commit `edc291c` |
| Spring Boot / Spring Data MongoDB / driver | 3.5.16 / 4.5.13 / 5.5.2 |
| Testcontainers | 1.21.4 |
| MongoDB | `mongo:7.0` (server 7.0.50) |
| Docker | 29.4.2, native: Ubuntu 26.04.1 LTS, 4 CPUs, 15.6 GiB |

## Bringing the backend up

Fresh JVM per sample, 15 timing samples and 5 resource samples per backend (medians), image already pulled. Container memory is what the cgroup is charged, page cache included.

| Metric | `jongodb` | `testcontainers` | jongodb uses |
| --- | ---: | ---: | ---: |
| Backend start → first `ping` reply | 374 ms | 2.15 s | 5.8× less |
| Whole process (JVM start → exit) | 777 ms | 2.25 s | 2.9× less |
| Test JVM CPU time (user + sys) | 1.03 s | 2.40 s | 2.3× less |
| mongod container CPU time | – | 1.19 s | – |
| Test JVM peak RSS | 96 MiB | 160 MiB | 1.7× less |
| Heap retained by the started backend | 5 MiB | 9 MiB | 2.0× less |
| Classes loaded to start it | 2277 | 4145 | 1.8× less |
| mongod container memory, peak while starting | – | 253 MiB | – |
| mongod container memory, idle after start | – | 85 MiB | – |
| Ryuk sidecar container memory | – | 3 MiB | – |
| **Total peak memory to get an empty database (JVM + containers)** | 96 MiB | 415 MiB | 4.3× less |

## Running the suite (40 tests in 6 classes, one Spring context)

11 timing runs and 5 resource runs per backend (medians), after 1 discarded warm-up run.

| Metric | `jongodb` | `testcontainers` | jongodb uses |
| --- | ---: | ---: | ---: |
| Whole process (JVM start → exit) | 3.76 s | 5.46 s | 1.5× less |
| Test JVM CPU time (user + sys) | 10.55 s | 10.84 s | 1.0× less |
| mongod container CPU time | – | 1.50 s | – |
| Test JVM peak RSS | 338 MiB | 324 MiB | 1.0× more |
| Test JVM heap peak | 131 MiB | 85 MiB | 1.5× more |
| Test JVM heap after final GC | 37 MiB | 26 MiB | 1.4× more |
| mongod container memory peak | – | 253 MiB | – |
| Ryuk sidecar container memory | – | 3 MiB | – |
| **Total peak memory (JVM + containers)** | 338 MiB | 579 MiB | 1.7× less |

## 4 test JVMs at once

The same suite in 4 concurrent JVMs, as with Gradle `maxParallelForks = 4`. Each Testcontainers JVM starts its own mongod and Ryuk.

| Metric | `jongodb` | `testcontainers` | jongodb uses |
| --- | ---: | ---: | ---: |
| All 4 JVMs finished | 14.50 s | 17.59 s | 1.2× less |
| Test JVM CPU time, summed | 55.82 s | 55.26 s | 1.0× more |
| mongod container CPU time, summed | – | 8.19 s | – |
| Test JVM peak RSS, summed | 1303 MiB | 1229 MiB | 1.1× more |
| mongod container memory peak, summed | – | 1025 MiB | – |
| Ryuk sidecar memory, summed | – | 11 MiB | – |
| **Total peak memory (JVMs + containers)** | 1303 MiB | 2265 MiB | 1.7× less |
| Containers started | 0 | 8 |  |

## Single-operation latency, 100 documents in the collection

Sync driver, one thread, 300 warm-up + 1000 measured calls per operation, 5 JVM forks (median of per-fork percentiles).

| Operation (p50 / p95) | `jongodb` | `testcontainers` | jongodb is |
| --- | ---: | ---: | ---: |
| insertOne | 517 µs / 793 µs | 1.24 ms / 2.26 ms | 2.4× faster |
| find by `_id` | 453 µs / 614 µs | 357 µs / 560 µs | 1.3× slower |
| find by indexed field | 799 µs / 1.35 ms | 846 µs / 1.13 ms | 1.1× faster |
| find by unindexed field + sort + limit 20 | 999 µs / 1.36 ms | 821 µs / 1.22 ms | 1.2× slower |
| updateOne (`$set` + `$inc`) | 266 µs / 482 µs | 1.01 ms / 1.72 ms | 3.8× faster |
| aggregate (`$match` + `$group` + `$sort` + `$limit`) | 1.32 ms / 1.78 ms | 942 µs / 1.27 ms | 1.4× slower |
| deleteOne | 156 µs / 254 µs | 1.01 ms / 1.69 ms | 6.5× faster |

## Single-operation latency, 1,000 documents in the collection

Sync driver, one thread, 300 warm-up + 1000 measured calls per operation, 5 JVM forks (median of per-fork percentiles).

| Operation (p50 / p95) | `jongodb` | `testcontainers` | jongodb is |
| --- | ---: | ---: | ---: |
| insertOne | 457 µs / 832 µs | 1.09 ms / 2.08 ms | 2.4× faster |
| find by `_id` | 433 µs / 651 µs | 371 µs / 557 µs | 1.2× slower |
| find by indexed field | 573 µs / 887 µs | 419 µs / 596 µs | 1.4× slower |
| find by unindexed field + sort + limit 20 | 1.40 ms / 2.24 ms | 993 µs / 1.08 ms | 1.4× slower |
| updateOne (`$set` + `$inc`) | 380 µs / 643 µs | 1.01 ms / 1.71 ms | 2.7× faster |
| aggregate (`$match` + `$group` + `$sort` + `$limit`) | 1.85 ms / 2.58 ms | 1.19 ms / 1.56 ms | 1.6× slower |
| deleteOne | 278 µs / 437 µs | 1.00 ms / 1.68 ms | 3.6× faster |

## Single-operation latency, 20,000 documents in the collection

Sync driver, one thread, 300 warm-up + 1000 measured calls per operation, 5 JVM forks (median of per-fork percentiles).

| Operation (p50 / p95) | `jongodb` | `testcontainers` | jongodb is |
| --- | ---: | ---: | ---: |
| insertOne | 1.50 ms / 2.06 ms | 1.05 ms / 2.03 ms | 1.4× slower |
| find by `_id` | 1.55 ms / 2.29 ms | 380 µs / 551 µs | 4.1× slower |
| find by indexed field | 1.59 ms / 1.84 ms | 397 µs / 565 µs | 4.0× slower |
| find by unindexed field + sort + limit 20 | 25.28 ms / 30.91 ms | 6.47 ms / 6.74 ms | 3.9× slower |
| updateOne (`$set` + `$inc`) | 2.28 ms / 3.11 ms | 1.01 ms / 1.71 ms | 2.3× slower |
| aggregate (`$match` + `$group` + `$sort` + `$limit`) | 24.88 ms / 30.07 ms | 7.70 ms / 8.65 ms | 3.2× slower |
| deleteOne | 2.61 ms / 3.47 ms | 1.01 ms / 1.69 ms | 2.6× slower |

## Where the data lives

Memory added by loading the collection, and how long the load took.

| Collection | `jongodb` | `testcontainers` |
| --- | --- | --- |
| 100 documents | 1 MiB JVM heap, loaded in 50 ms | 0 MiB container, loaded in 33 ms |
| 1,000 documents | 3 MiB JVM heap, loaded in 126 ms | 2 MiB container, loaded in 68 ms |
| 20,000 documents | 62 MiB JVM heap, loaded in 720 ms | 28 MiB container, loaded in 459 ms |

## What has to be on the machine

| | Size |
| --- | ---: |
| jongodb jar + its only runtime dependency (`org.mongodb:bson`) | 491 KiB + 515 KiB |
| `mongo:7.0` image | 287 MiB, 1.2GB unpacked |
| `testcontainers/ryuk:0.12.0` image | 11 MiB |
| Testcontainers client jars on the test classpath (8 jars) | 22 MiB |
| Time to `docker pull mongo:7.0` on this machine (image was not cached) | 6.1 s |

