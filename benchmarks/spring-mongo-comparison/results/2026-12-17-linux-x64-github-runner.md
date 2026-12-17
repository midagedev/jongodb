# jongodb vs MongoDB Testcontainers — 2026-12-17

## Environment

| | |
| --- | --- |
| CPU | Intel(R) Xeon(R) 6975P-C (4 logical CPUs) |
| RAM | 15 GiB |
| OS | Ubuntu 26.04.1 LTS (x86_64) |
| JDK | OpenJDK Runtime Environment Temurin-21.0.13.1+2 (build 21.0.13.1+2-LTS) |
| Test JVM flags | `-Xmx512m` |
| jongodb | commit `2d8cc4d` (`v0.1.14-2-g2d8cc4d`) |
| Spring Boot / Spring Data MongoDB / driver | 3.5.16 / 4.5.13 / 5.5.2 |
| Testcontainers | 1.21.4 |
| MongoDB | `mongo:7.0` (server 7.0.50) |
| Docker | 29.4.2, native: Ubuntu 26.04.1 LTS, 4 CPUs, 15.3 GiB |
| Host CPU busy before each round, benchmark idle | median 0%, max 26% of all CPUs |

## Bringing the backend up

Fresh JVM per sample, 15 timing samples and 5 resource samples per backend (medians), image already pulled. Container memory is what the cgroup is charged, page cache included.

| Metric | `jongodb` | `testcontainers` | jongodb uses |
| --- | ---: | ---: | ---: |
| Backend start → first `ping` reply | 344 ms | 1.97 s | 5.7× less |
| Whole process (JVM start → exit) | 742 ms | 2.07 s | 2.8× less |
| Test JVM CPU time (user + sys) | 0.98 s | 2.39 s | 2.4× less |
| mongod container CPU time | – | 1.08 s | – |
| Test JVM peak RSS | 95 MiB | 161 MiB | 1.7× less |
| Heap retained by the started backend | 5 MiB | 9 MiB | 2.1× less |
| Classes loaded to start it | 2280 | 4145 | 1.8× less |
| mongod container memory, peak while starting | – | 246 MiB | – |
| mongod container memory, idle after start | – | 85 MiB | – |
| Ryuk sidecar container memory | – | 3 MiB | – |
| **Total peak memory to get an empty database (JVM + containers)** | 95 MiB | 410 MiB | 4.3× less |

## Running the suite (40 tests in 6 classes, one Spring context)

11 timing runs and 5 resource runs per backend (medians), after 1 discarded warm-up run.

| Metric | `jongodb` | `testcontainers` | jongodb uses |
| --- | ---: | ---: | ---: |
| Whole process (JVM start → exit) | 3.63 s | 5.19 s | 1.4× less |
| Test JVM CPU time (user + sys) | 10.40 s | 10.60 s | 1.0× less |
| mongod container CPU time | – | 1.47 s | – |
| Test JVM peak RSS | 327 MiB | 297 MiB | 1.1× more |
| Test JVM heap peak | 116 MiB | 94 MiB | 1.2× more |
| Test JVM heap after final GC | 37 MiB | 26 MiB | 1.4× more |
| mongod container memory peak | – | 254 MiB | – |
| Ryuk sidecar container memory | – | 3 MiB | – |
| **Total peak memory (JVM + containers)** | 327 MiB | 553 MiB | 1.7× less |

## 4 test JVMs at once

The same suite in 4 concurrent JVMs, as with Gradle `maxParallelForks = 4`. Each Testcontainers JVM starts its own mongod and Ryuk.

| Metric | `jongodb` | `testcontainers` | jongodb uses |
| --- | ---: | ---: | ---: |
| All 4 JVMs finished | 13.25 s | 15.80 s | 1.2× less |
| Test JVM CPU time, summed | 50.49 s | 51.02 s | 1.0× less |
| mongod container CPU time, summed | – | 7.33 s | – |
| Test JVM peak RSS, summed | 1265 MiB | 1184 MiB | 1.1× more |
| mongod container memory peak, summed | – | 1020 MiB | – |
| Ryuk sidecar memory, summed | – | 10 MiB | – |
| **Total peak memory (JVMs + containers)** | 1265 MiB | 2215 MiB | 1.8× less |
| Containers started | 0 | 8 |  |

## Single-operation latency, 100 documents in the collection

Sync driver, one thread, 300 warm-up + 1000 measured calls per operation, 5 JVM forks (median of per-fork percentiles).

| Operation (p50 / p95) | `jongodb` | `testcontainers` | jongodb is |
| --- | ---: | ---: | ---: |
| insertOne | 346 µs / 577 µs | 995 µs / 1.25 ms | 2.9× faster |
| find by `_id` | 183 µs / 392 µs | 304 µs / 478 µs | 1.7× faster |
| find by indexed field | 687 µs / 1.16 ms | 639 µs / 1.08 ms | 1.1× slower |
| find by unindexed field + sort + limit 20 | 724 µs / 1.14 ms | 690 µs / 798 µs | 1.0× slower |
| updateOne (`$set` + `$inc`) | 132 µs / 257 µs | 995 µs / 1.16 ms | 7.5× faster |
| aggregate (`$match` + `$group` + `$sort` + `$limit`) | 306 µs / 535 µs | 812 µs / 1.14 ms | 2.7× faster |
| deleteOne | 51 µs / 117 µs | 995 µs / 1.16 ms | 19.4× faster |

## Single-operation latency, 1,000 documents in the collection

Sync driver, one thread, 300 warm-up + 1000 measured calls per operation, 5 JVM forks (median of per-fork percentiles).

| Operation (p50 / p95) | `jongodb` | `testcontainers` | jongodb is |
| --- | ---: | ---: | ---: |
| insertOne | 321 µs / 538 µs | 993 µs / 1.82 ms | 3.1× faster |
| find by `_id` | 182 µs / 430 µs | 313 µs / 522 µs | 1.7× faster |
| find by indexed field | 484 µs / 715 µs | 353 µs / 537 µs | 1.4× slower |
| find by unindexed field + sort + limit 20 | 1.05 ms / 1.63 ms | 874 µs / 1.04 ms | 1.2× slower |
| updateOne (`$set` + `$inc`) | 112 µs / 253 µs | 994 µs / 1.17 ms | 8.9× faster |
| aggregate (`$match` + `$group` + `$sort` + `$limit`) | 557 µs / 949 µs | 1.13 ms / 1.46 ms | 2.0× faster |
| deleteOne | 65 µs / 132 µs | 994 µs / 1.16 ms | 15.4× faster |

## Single-operation latency, 20,000 documents in the collection

Sync driver, one thread, 300 warm-up + 1000 measured calls per operation, 5 JVM forks (median of per-fork percentiles).

| Operation (p50 / p95) | `jongodb` | `testcontainers` | jongodb is |
| --- | ---: | ---: | ---: |
| insertOne | 251 µs / 464 µs | 995 µs / 1.20 ms | 4.0× faster |
| find by `_id` | 171 µs / 435 µs | 308 µs / 497 µs | 1.8× faster |
| find by indexed field | 1.53 ms / 2.10 ms | 332 µs / 501 µs | 4.6× slower |
| find by unindexed field + sort + limit 20 | 8.99 ms / 11.45 ms | 5.99 ms / 6.28 ms | 1.5× slower |
| updateOne (`$set` + `$inc`) | 108 µs / 239 µs | 995 µs / 1.16 ms | 9.2× faster |
| aggregate (`$match` + `$group` + `$sort` + `$limit`) | 3.81 ms / 4.82 ms | 7.08 ms / 7.82 ms | 1.9× faster |
| deleteOne | 232 µs / 344 µs | 995 µs / 1.16 ms | 4.3× faster |

## Where the data lives

Memory added by loading the collection, and how long the load took.

| Collection | `jongodb` | `testcontainers` |
| --- | --- | --- |
| 100 documents | 1 MiB JVM heap, loaded in 40 ms | 8 MiB container, loaded in 29 ms |
| 1,000 documents | 4 MiB JVM heap, loaded in 116 ms | 8 MiB container, loaded in 66 ms |
| 20,000 documents | 64 MiB JVM heap, loaded in 600 ms | 28 MiB container, loaded in 374 ms |

## What has to be on the machine

| | Size |
| --- | ---: |
| jongodb jar + its only runtime dependency (`org.mongodb:bson`) | 703 KiB + 515 KiB |
| `mongo:7.0` image | 287 MiB, 1.2GB unpacked |
| `testcontainers/ryuk:0.12.0` image | 11 MiB |
| Testcontainers client jars on the test classpath (8 jars) | 22 MiB |
| Time to `docker pull mongo:7.0` on this machine (image was not cached) | 4.6 s |

