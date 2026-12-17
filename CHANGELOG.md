# Changelog

All notable changes to this project are documented in this file.

## [Unreleased]

### Changed
- Default local project version moved to `0.1.14-SNAPSHOT`.
- README measurements against MongoDB Testcontainers re-run with 0.1.14 on macOS and the GitHub Linux runner. The benchmark harness now records how busy the host CPU was before each round, can wait while it is busy (`--max-busy`), and names the measured release with `git describe`.

## [0.1.14] - 2026-12-17

### Added
- Aggregation expression variables: `$let`, `$map`, `$filter` (`limit`), and `$reduce` bind `$$this`, `$$value`, and named variables in nested scopes; `$$REMOVE` omits a field and `$$ROOT.x`/`$$CURRENT.x` paths resolve. An undefined variable fails with `Use of undefined variable`.
- Aggregation array and set expressions: `$arrayElemAt`, `$first`, `$last`, `$in`, `$indexOfArray`, `$slice`, `$reverseArray`, `$concatArrays`, `$isArray`, `$range`, `$zip`, `$arrayToObject`, `$objectToArray`, `$anyElementTrue`, `$allElementsTrue`, `$sortArray`, `$setUnion`, `$setIntersection`, `$setDifference`, `$setEquals`, `$setIsSubset`, and `$switch`.
- Aggregation arithmetic and conversion expressions: `$abs`, `$ceil`, `$floor`, `$round`, `$trunc`, `$mod`, `$pow`, `$sqrt`, `$exp`, `$ln`, `$log`, `$log10`, array forms of `$sum`/`$avg`/`$stdDevPop`/`$stdDevSamp`, `$toInt`, `$toLong`, `$toDouble`, `$toDecimal`, `$toBool`, `$toObjectId`, `$toDate`, `$convert`, and `$isNumber`.
- Aggregation string, date, and object expressions: `$regexMatch`, `$regexFind`, `$regexFindAll`, `$replaceOne`, `$replaceAll`, `$ltrim`, `$rtrim`, `$indexOfCP`, `$indexOfBytes`, `$strcasecmp`, `$substr`, `$substrBytes`, `$strLenBytes`, `$dateAdd`, `$dateSubtract`, `$dateDiff`, `$dateFromString`, `$dateFromParts`, `$dateToParts`, `$getField`, `$setField`, and `$unsetField`.
- `$group` accumulators `$count`, `$stdDevPop`, `$stdDevSamp`, `$top`, and `$bottom`.
- Query operators `$bitsAnySet`, `$bitsAllClear`, `$bitsAnyClear`, and top-level `$comment`; `$bitsAllSet` accepts binary data and bit positions above 63; `$type` accepts a list of types and every BSON type name and code.
- `find` projections compute fields with aggregation expressions (`{total: {$multiply: ["$price", "$qty"]}}`, `"$name"`, literals). `findAndModify` uses the same projection, so `$slice`, `$elemMatch`, and positional `$` work there too.
- `hint`, `min`, and `max` on `find`: results come back in the order of the hinted index and within its bounds, and `$natural: -1` reverses the scan.
- Collection validators: `create` and `collMod` store `validator`, `validationLevel`, and `validationAction`, and every write path enforces them, including `$out`/`$merge` and transactions. A rejected document fails with `Document failed validation` (121) and `errInfo`; `bypassDocumentValidation` skips the check, `listCollections` reports the options, and state export/import keeps them. A validator the query matcher cannot evaluate is rejected instead of ignored.
- `$jsonSchema` keywords `type`, `exclusiveMinimum`/`exclusiveMaximum`, `multipleOf`, `minLength`/`maxLength`, `pattern`, `items`, `additionalItems`, `minItems`/`maxItems`, `uniqueItems`, `minProperties`/`maxProperties`, `patternProperties`, `dependencies`, `allOf`/`anyOf`/`oneOf`/`not`, `title`, and `description`.
- Positional update paths: `$` (the array element the query matched), `$[]`, and `$[identifier]` work with every update operator the server allows them for, nested and with several identifiers. `arrayFilters` accept conditions on the element itself (`{x: {$gte: 2}}`) and `$and`/`$or`; they were limited to `$set`/`$unset` on one field path.
- `$bit` update operator.
- Aggregation stages `$bucket`, `$bucketAuto` (with `granularity`), `$sample`, `$redact`, `$densify`, `$fill` (`value`, `locf`, `linear`), `$documents`, and `$indexStats`. `$collStats` accepts following stages.
- `$setWindowFields` accumulators with `documents` and `range` windows (including `unit`), and `$locf`/`$linearFill`. `$derivative`, `$integral`, `$expMovingAvg`, and `$covariancePop`/`$covarianceSamp` are rejected.
- `$graphLookup` `depthField` and `restrictSearchWithMatch`; `$lookup` with `localField`/`foreignField` and `pipeline` together.
- `$merge` `on`, `let`, `whenMatched` (all modes, including a pipeline with `$$new`), and `whenNotMatched`; `$merge` and `$out` accept a target in another database.
- Command-level `let` for `aggregate`, `find`, `update`, `delete`, `findAndModify`, and `bulkWrite`, and the `c` constants of an update statement. `count` and `distinct` reject `let`, as MongoDB 7.0 does; the option was ignored before.
- Views: `create` with `viewOn` and `pipeline`, reads through them in every command and in `$lookup`, `$unionWith`, and `$graphLookup`, `collMod`, and `listCollections` with type `view`. Writes and index commands fail with `CommandNotSupportedOnView` (166).
- Capped collections: `create` with `capped`, `size`, and `max`, `convertToCapped`, `collMod` `cappedSize`/`cappedMax`, and tailable cursors with and without `awaitData`. The oldest documents are dropped when a limit is exceeded.
- A default `collation` on `create` applies to every command, index, and unique key of the collection that names no other. These options were rejected, so an application that creates such collections at startup failed.

### Changed
- `$add`, `$subtract`, and `$multiply` over ints return an int and widen to long only when the result needs it; they always returned a long before. Doubles use binary arithmetic (`0.1 + 0.2` is `0.30000000000000004`), and any decimal operand gives a decimal result.
- A malformed filter fails before any document is read. `{$bad: 1}`, a top-level `$not`, an empty `$or`, and a missing hinted index were accepted and returned nothing or everything; they are `BadValue` errors now, also on an empty collection. `$where` and `$text`, which matched nothing, are rejected as unsupported.
- `find` rejects unknown fields (40415), a negative `limit` or `skip` (51024), and `returnKey`/`showRecordId`, which it ignored before.
- A failing statement in `update`, `delete`, or `insert` is reported in `writeErrors`, as on the server, so drivers throw `MongoWriteException` or `MongoBulkWriteException` with the counts of the other statements instead of `MongoCommandException`; unordered writes run the remaining statements. Features jongodb does not support still fail the whole command.
- `listIndexes` has the server's shape: no `unique` on `_id_`, no `ns`, an int32 `expireAfterSeconds`, collations with their defaults, and `NamespaceNotFound` (26) for a missing collection. `drop` of a missing collection and `create` of an existing one with the same options succeed, as on MongoDB 7.0.
- `insert` rejects an `_id` that is an array, a regular expression, or undefined (53), and an empty batch fails with `InvalidLength` (16). The `count` response has an int `n` and no longer an extra `count` field.
- Commands are checked as the server checks them: an unknown field in `insert`, `update`, `delete`, `aggregate`, `count`, `createIndexes`, and others is an error (40415), as are a missing required field (40414), a negative `maxTimeMS`, and an invalid collection name (73). Typos in raw commands were ignored before.
- `createIndexes` validates index specifications: key values and names, unknown options (197), compound TTL indexes, `sparse` together with `partialFilterExpression`, and operators a partial index does not allow (67). A document with two parallel arrays in a compound index is rejected (171).
- `collation` requires a `locale` MongoDB knows (`ko`, not `ko_KR`).
- Unique indexes keep their keys in hash maps: a single insert, update, or delete no longer reads the whole collection, and neither does a filter with an equality or `$in` condition on `_id` or another unique field. With 20,000 documents, `insertOne` went from 4.2 ms to 0.08 ms and `updateOne` by `_id` from 4.3 ms to 0.07 ms.
- Transactions share unchanged documents with the collection instead of copying the whole database at the start and comparing all of it at commit. With 20,000 documents, a transaction with one insert took 148 ms and takes 6 ms; one that writes to another collection took 35 ms and takes 1 ms. An aggregation whose first `$match` names a unique field reads only the documents it names.
- A transaction keeps the position of the documents it updates; they moved to the end of the collection.
- `find({_id: {$in: [...]}})` without a sort returns documents in `_id` order, as the server's index scan does, instead of insertion order.
- A multi-document update changes documents one after the other, as on the server: a failure leaves the earlier ones updated, and a key that a later document would free is still taken. It changed nothing on failure before.
- `BadValue` errors carry code 2, as on the server, instead of 14. A filter error names the server's code where it has its own, such as 51091 for an invalid regular expression.
- An unexpected failure while handling a command now answers with error code 1 (`InternalError`) instead of closing the connection.
- `create` and `collMod` no longer ignore `validator`, so fixtures that violate their own validator now fail.
- `$expr` in queries evaluates with the aggregation expression evaluator, so every supported aggregation expression works in `find`, `$match`, and `$lookup` pipelines. Comparisons now follow BSON type order (`{$gt: ["$name", 100]}` is true for a string) and an empty string is truthy, as on the server; unsupported operators report `aggregation.expression.<op>` instead of `query.expr_operator.<op>`.
- Aggregation field paths traverse arrays: `$items.price` over an array of documents yields the array of each element's `price` instead of nothing.
- Updates add new fields in the server's order (by name, array indexes by value) instead of the order in the command, and upserts put `_id` first.
- Upserts also take field values from single-element `$in`, `$all`, and `$or` conditions, and fail when the query gives a field two values. `{_id: {$type: "null"}}` upserts a generated `_id`, as on the server.
- `findAndModify` applies `fields` with the same projection code as `find`, so `$slice`, `$elemMatch`, positional `$`, and paths through arrays work and mixed projections fail with 31254/31253.
- `$unset` with a document, `$limit: 0`, and unknown stage options are errors, as on the server. `aggregate: 1` with a stage that needs a collection fails with `InvalidNamespace` (73) instead of `BadValue`.
- `$percentile` and `$median` return an input value (the server's `approximate` method) instead of interpolating between two.

### Fixed
- The testkit's real-mongod backend rejected an empty replacement document before sending it, which MongoDB accepts; the Official Suite strict gate reported two false mismatches.
- A transaction that changed several collections and conflicted in one of them left its changes in the others. A commit now applies everything or nothing.
- A unique key that another write took during a transaction fails the commit with a retryable `WriteConflict` (112), as on the server, instead of an internal error.
- Duplicate key errors name the collection and print values as the server does (`ObjectId('...')`), and carry `keyPattern` and `keyValue`. A unique index treats `[]` and `null` as different values.
- A replacement without `_id` counts as a modification even if nothing changes, and a pipeline update that only changes a number type or the field order counts as one too.
- `insert` stores `_id` as the first field, wherever the client put it.
- `listIndexes` reports `hidden`, `background`, text index weights and language, and 2dsphere versions, and state export keeps them. `listCollections` filters accept query operators.
- `collation` applies to `update` and `delete` (filter, `$` position, `$pull`, `$addToSet`, `arrayFilters`); it was checked and then ignored, so those commands could miss documents. A `hint` naming a missing index fails on `update`, `delete`, and `findAndModify`.
- `update` without `upsert` and `delete` no longer create a missing collection.
- Rejected updates carry the server's error code: 9 for an unknown operator, 14 for `$inc` on text, 28 for a path through a scalar, 40 for conflicting paths, 66 for a change of `_id`.
- `$unset` of an array element leaves `null` in its place, and a numeric path segment past the end of an array pads it with `null`.
- Update operators that would change `_id` are rejected, and one that sets the same value is accepted. Conflicting paths are detected across operators, `$[]`, and `$`.
- `$push` with `$sort` by field accepts arrays that mix documents and other values, and appends a document such as `{$slice: 1}` as a value when there is no `$each`. `$set` to an equal number of another type or to a document with another field order is a change.
- `findAndModify` with `{_id: 1}` as `fields` returned the whole document.
- `$project`, `$unset`, `$set`, and `$addFields` follow nested documents and arrays: `{"items.sku": 1}` keeps the field of every array element, `{o: {k: 1}}` projects inside `o`, and `$set: {o: {b: 1}}` merges into an existing `o` instead of replacing it. Output fields keep the server's order. Pipeline updates behave the same.
- `$push` and `$addToSet` in `$group` skip missing fields instead of collecting `null`.
- `$sortByCount`, `$rank`, `$denseRank`, and `$documentNumber` return an int instead of a long.
- `$sort`, `$group`, `$lookup`, and expression comparisons in a pipeline use the command's collation.
- `$in`, `$indexOfArray`, and `$ifNull` distinguish a missing field from `null`.
- `$inc` and `$mul` on `Decimal128` fields computed a double or an int (`1.25` multiplied by 2 became `2`); they keep exact decimals. An integer result outside the long range is an error instead of wrapping around or becoming a double.
- Queries compare documents and arrays as whole values: `{item: {sku: "a", qty: 1}}` matches an equal array element, field order matters (also in unique indexes, so `_id: {a: 1, b: 2}` and `_id: {b: 2, a: 1}` are two documents), and `$gt`/`$lt` work on documents, arrays, `null`, `MinKey`/`MaxKey`, timestamps, and binary data.
- `{"items.sku": null}` no longer matches `items: []` or an array of scalars, and does match when one element of an array lacks the field. `$all` works on scalar fields and on paths through documents. `$mod` truncates its operands. A filter on a DBRef value works.
- Inclusion projections return fields in document order and drop array elements that cannot hold the projected field.
- Sorting on a path that some array elements lack counts those as `null`; `"items.0"` sorts by position; timestamps, binary data, and documents sort by value instead of by text.
- `distinct` returns sorted values, treats `1`, `NumberLong(1)`, and `1.0` as one value, and unwinds a single array level.
- `$add` and `$subtract` accept dates: date plus or minus milliseconds, and the difference of two dates in milliseconds.
- `$sum` and `$avg` in `$group` and as expressions keep decimals, compensate double rounding, and accept NaN and infinity. `$round` and `$trunc` round the stored binary value, and `$toDecimal` of a double keeps 15 digits.
- `$dateDiff` in hours, minutes, and seconds no longer counts a daylight-saving change as elapsed time.
- `Decimal128` NaN, infinity, and negative zero no longer fail queries and expressions that touch them, and NaN sorts below every other number.
- `find().sort()` orders `Decimal128` values numerically with bson 4.x; they were compared as text.
- Unique indexes on array paths index each element (multikey): `items.key` no longer reads every array of documents as `null` and rejects unrelated inserts, and `tags: ["y"]` now collides with a stored `tags: ["x", "y"]`. The duplicate key error names the colliding element value.

## [0.1.13] - 2026-11-27

### Fixed
- `$elemMatch` criteria that combine field predicates with `$and`/`$or`/`$nor` (for example `{type: "PAID", $or: [...]}`) match the field predicates against each element instead of failing with `unsupported query operator`.

## [0.1.12] - 2026-11-27

### Changed
- Unique index checks on insert, upsert, and update compare only the written documents against hashed index keys, so a single write is linear in collection size instead of quadratic (one insert into 20k documents: ~2.5s → ~4ms). Duplicate detection and the reported duplicate key are unchanged.

## [0.1.11] - 2026-11-12

### Added
- Added administrative and diagnostic commands for `mongosh`/GUI tools: `listDatabases`, `create`, `dropIndexes`, `renameCollection`, `collMod` (TTL), `dbStats`/`collStats`/`$collStats`, `serverStatus`, `hostInfo`, `connectionStatus`, `explain` (honest `COLLSCAN`), `replSetGetStatus`, session commands that abort open transactions, and `$currentOp`/`killOp`; reads of a missing collection no longer create it.
- Added `$changeStream` cursors (collection, database, and cluster scope) with resume tokens, `fullDocument: updateLookup`, `getMore` await, and events for transactional commits and TTL deletes.
- Added `$push` (with `$each`/`$position`/`$sort`/`$slice`), `$pull`, `$pullAll`, `$pop`, `$mul`, `$rename`, and `$currentDate` update operators.
- Added `jongodbState` (named snapshots, `mongodump`-layout export/import), launcher `--load`/`--persist`, and `JongodbEmbeddedInitializer` for running jongodb inside an application's JVM with persisted state.
- Added timezone-aware `$dateToString` and date-part expressions, string expressions (`$concat`, `$toLower`, `$toUpper`, `$toString`, `$substrCP`, `$split`, `$strLenCP`, `$trim`), `$size`, `$$NOW`, and `$$CLUSTER_TIME`; `$dateTrunc` accepts non-UTC timezones.
- Added `find` projection, `$jsonSchema` queries, unordered `insert`, and transaction `WriteConflict` (112, `TransientTransactionError`) on concurrent commits.

### Changed
- `findAndModify` selects and writes under the collection lock, so concurrent `findOneAndUpdate` calls claim each document once; its `sort` now orders like `find`.
- Query equality, `$in`/`$nin`, and unique index keys compare numbers by value across int/long/double/decimal.
- `find` sort ranks null and missing equally and orders arrays by their min/max element.
- `$group` keys compare numbers by value.
- Duplicate-key inserts return `ok: 1` with `writeErrors` instead of a command error.
- `createIndexes` returns 85/86 for conflicting specs and treats an identical spec as a no-op.
- int32 `$inc` overflow promotes to int64.
- The single-node replica-set profile accepts `primaryPreferred`, `secondaryPreferred`, and `nearest` read preferences.

## [0.1.10] - 2026-07-21

### Added
- Added MongoDB-style `$min`/`$max` update operators with BSON ordering, mixed numeric types, dates, dotted paths, upserts, and modifier conflict detection.
- Added expression-based aggregation-pipeline updates for `$addFields`/`$set`, `$project`/`$unset`, and `$replaceRoot`/`$replaceWith`.
- Added aggregation expressions for conditional/comparison/type/null handling, min/max, basic arithmetic, `$mergeObjects`, and UTC `$dateTrunc` with calendar units and `binSize`.
- Expanded `$group` with core, set/object merge, percentile/median, and first/last/min/max/top/bottom N accumulators.
- Added `$setWindowFields` partition/sort support with `$shift`, `$documentNumber`, `$rank`, and `$denseRank`.

## [0.1.9] - 2026-05-09

### Added
- Added `$unwind.includeArrayIndex` support, including MongoDB-compatible `null` index handling for scalar and preserved null/missing/empty inputs.
- Added `listCollections`, `drop`, and `dropDatabase` command handlers for metadata lookup and fixture cleanup flows.
- Added UTF `runCommand` importer support for `listCollections`, `distinct`, `drop`, and `dropDatabase`.
- Added tier-0 TTL runtime pruning for single-field `expireAfterSeconds` indexes using deterministic lazy cleanup.
- Added regression coverage for `findOneAndUpdate`/upsert duplicate-key behavior when `_id` matches an existing document but other predicates do not, including `$and`-wrapped filters.
- Added declarative fixture manifest schema (`fixture-manifest.v1`) with standardized `dev`/`smoke`/`full` profile model.
- Added fixture manifest loader/validator with path-aware aggregated validation errors.
- Added deterministic fixture extraction planner + profile fingerprint generation.
- Added fixture manifest CLI utility (`FixtureManifestTool`) and Gradle task (`fixtureManifestPlan`) for profile plan validation/output.
- Added sample fixture manifest templates under `testkit/fixture/manifests`.
- Added fixture manifest onboarding documentation (`docs/FIXTURE_MANIFEST.md`).
- Added fixture usage/operations playbook (`docs/FIXTURE_PLAYBOOK.md`) for developer/reviewer/operator workflows.
- Added Node adapter replica-set profile contract tests for URI/env propagation and `hello` handshake invariants.
- Added Node adapter topology-profile/URI option sync validation with mismatch regression tests.
- Added Jest global setup/teardown stabilization for idempotent state reuse and stale state auto-recovery.
- Added Vitest workspace helper for project-level DB/env isolation policy.
- Added Nest Jest adapter hardened defaults (`MONGODB_URI`+`DATABASE_URL`, worker DB isolation) with override coverage.
- Added Express integration smoke scenario and recipe coverage in node-compat suite.
- Added Koa integration smoke scenario and recipe coverage in node-compat suite.
- Added Mongoose transaction/session smoke harness scenario with session visibility/commit coverage.
- Added TypeORM MongoDB repository CRUD smoke harness scenario in node-compat suite.
- Added Prisma MongoDB provider CRUD smoke harness with generated client workflow in node-compat suite.
- Added node adapter compatibility CI matrix across Ubuntu/macOS and Node 20/22.
- Added npm release pipeline tarball attestation flow (`actions/attest-build-provenance`) for binary/core Node packages.
- Added Node adapter canary pre-release workflow with canary dist-tag publish automation and attested tarball flow.
- Added Node adapter semver/compatibility policy documentation (`docs/NODE_SEMVER_POLICY.md`).
- Added dedicated migration guide from `mongodb-memory-server` to `@jongodb/memory-server`.
- Added Node adapter troubleshooting playbook mapped by error signatures.
- Added strict Node API type coverage report workflow and export coverage report artifact.
- Added ESM/CJS dual-export contract smoke checks for Node adapter entrypoints.
- Added Node cold-start benchmark suite with CI budget gate and report artifacts.
- Added runtime launcher log secret redaction policy and regression coverage.
- Added Node debug bundle collector CLI and issue template for reproducible support reports.
- Added startup latency telemetry hook for launch attempts (including auto fallback success/failure events).
- Added `node:doctor` launcher preflight diagnostics command with structured report output.
- Added Java classpath auto-discovery fallback hardening for `auto`/`java` launch modes with configurable probe command/cwd.
- Added runtime SHA-256 binary integrity verification for bundled binaries and explicit `binaryChecksum`/`JONGODB_BINARY_CHECKSUM` paths.
- Added local classpath-discovery artifact cache with TTL/quota pruning policy and configurable cache limits.
- Added process-exit launcher cleanup hook (`cleanupOnProcessExit`) to reduce orphan runtime processes after abrupt test termination.
- Added fixed-port collision retry/backoff strategy (`portRetryAttempts`, `portRetryBackoffMs`) with next-port fallback behavior.
- Added structured runtime logging contract (`onLog`, `logFormat`) with expanded log levels (`error`/`warn`/`info`/`debug`).

### Fixed
- Fixed insert parity for documents missing `_id` by assigning an `ObjectId` before unique-index validation.
- Fixed release-gate runOn lanes to keep `mongos-unpin` and `client-bulkWrite-errors*` suites gated until their exact differential contracts are implemented.
- Fixed deterministic R3 parity mismatches for dollar-prefixed `_id` subfields, replacement-style `updateMany`, and `createIndexes` inside transactions.
- Fixed upsert seed extraction to honor equality clauses nested inside `$and`, restoring duplicate-key behavior for `findOneAndUpdate` lock-style filters.

### Changed
- Default local project version moved to `0.1.9-SNAPSHOT` before the `v0.1.9` release.

## [0.1.3] - 2026-02-24

### Added
- Added real-mongod differential execution adapter path for UTF `bulkWrite` scenarios.
- Added transaction regression coverage for:
  - repeated `commitTransaction` replay behavior
  - `abortTransaction` after `commitTransaction`
  - commit-time write conflict handling across concurrent transactions
- Added explicit engine exception type for commit-time write conflict detection.

### Fixed
- Resolved remaining official UTF differential mismatches for imported `crud`, `transactions`, and `sessions` suites.
- Fixed `bulkWrite` update validation to require atomic-modifier style updates.
- Fixed `replaceOne` validation parity in real-mongod differential backend.
- Fixed null `_id` upsert result propagation so update/replace upsert counters align with reference behavior.

### Changed
- Added default `_id` unique index behavior to the in-memory collection store.
- Strengthened transaction terminal-state handling (`COMMITTED`/`ABORTED`) for retry and post-terminal command semantics.
- Updated compatibility scorecard snapshot to current `failureCount=0` R3 ledger evidence.
- Default local project version moved to `0.1.3-SNAPSHOT`.

## [0.1.2] - 2026-02-24

### Added
- Added single-hook Spring test bootstrap annotation: `@JongodbMongoTest`.
- Added command handlers for `countDocuments`, `replaceOne`, `findOneAndUpdate`, `findOneAndReplace`.
- Added ordered `bulkWrite` core subset support.
- Expanded `findOneAndUpdate` / `findOneAndReplace` projection subset behavior.
- Added PR CI workflow `.github/workflows/ci-test-suite.yml` to enforce `clean test` on PRs and `main`.

### Fixed
- Included `aggregate` in transactional command routing so transaction-scoped aggregate operations use the transaction snapshot.
- Added regression coverage for transactional aggregate visibility and post-commit publish behavior.

### Changed
- Maven release workflow now runs `clean test` before staging/deploy.
- Default local project version moved to `0.1.2-SNAPSHOT`.
- Updated README and release docs to distinguish `v0.1.1` certification baseline from current `main`.

## [0.1.1] - 2026-02-24

### Fixed
- Replaced full-store transaction snapshot publish with namespace-aware merge on commit.
- Preserved out-of-transaction writes interleaved during an open transaction, including same-namespace writes with different `_id` values.

### Behavior
- Added deterministic same-document conflict policy: when transactional and non-transactional writes target the same `_id`, commit applies the transactional version.

### Testing
- Added mixed transactional/non-transactional regression scenarios for commit and abort paths.
- Expanded Spring compatibility matrix scenarios for multi-template transaction paths and interleaving write cases.
- Verified full test suite and Spring matrix evidence generation on release branch.

## [0.1.0] - 2026-02-24

Initial public release.

### Added
- In-memory MongoDB-compatible command engine for Spring integration tests.
- In-process command ingress with deterministic unsupported-feature responses.
- Differential/evidence tooling for compatibility and release readiness.

### Publishing
- Maven coordinate: `io.github.midagedev:jongodb:0.1.0`
- Maven path: `https://repo1.maven.org/maven2/io/github/midagedev/jongodb/0.1.0/`
- Initial Maven Central publish workflow run: `22334177236`
