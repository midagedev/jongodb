# Compatibility Matrix

Status date: 2026-10-15

This page describes implemented behavior in this repository. It is a code-level matrix, not a MongoDB claim.

Certification context:
- final scorecard: `docs/COMPATIBILITY_SCORECARD.md`
- support boundary: `docs/SUPPORT_MATRIX.md`
- complex-query certification: `docs/COMPLEX_QUERY_CERTIFICATION.md`
- release sign-off checklist: `docs/RELEASE_CHECKLIST.md`

## Command-Level Compatibility

| Command | Status | Notes |
| --- | --- | --- |
| `hello`, `isMaster` | Supported | Basic handshake shape; optional single-node replica-set profile adds `setName`/`hosts`/`primary`/`topologyVersion` fields |
| `ping` | Supported | Returns `{ok: 1}` |
| `buildInfo` | Partial | Stable subset of fields |
| `getParameter` | Partial | Only selected parameters |
| `insert` | Partial | Single/batch insert, ordered and unordered (`ordered=false`); duplicate keys, invalid `_id` values, and rejected documents return `ok: 1` with `writeErrors` (ordered stops at the first, unordered continues). Duplicate key entries carry `keyPattern` and `keyValue` |
| `find` | Partial | Core filter support; `let` variables in `$expr`; projection (inclusion, exclusion, dotted paths, `$slice`, `$elemMatch`, positional `$`, computed fields; mixed modes fail with 31254/31253); sort ranks null and missing equally and orders arrays by their min (ascending) or max (descending) element; collation subset (`locale`/`strength`/`caseLevel`) applied to query + sort; `hint` must name an existing index and sets the order when there is no `sort`, `min`/`max` bound the hinted index; `returnKey`/`showRecordId` are rejected |
| `aggregate` | Partial | Stages listed under Aggregation Stages; `let`; collation subset applied to matching, sorting, grouping, joins, and expression comparisons |
| `getMore` | Supported | Cursor paging; `$changeStream` cursors and tailable `awaitData` cursors wait for new data up to `maxTimeMS` (default 1s) |
| `killCursors` | Supported | Cursor cancellation |
| `createIndexes` | Partial | Specifications are validated with the server's codes (67, 197, 171 for parallel arrays); an identical spec is a no-op, a conflicting spec fails with `IndexOptionsConflict` (85) or `IndexKeySpecsConflict` (86); runtime semantics partial |
| `listIndexes` | Partial | Key, `unique`, `sparse`, `partialFilterExpression`, `collation` with defaults, `expireAfterSeconds`, `hidden`, text weights, and 2dsphere versions. A missing collection fails with `NamespaceNotFound` (26) |
| `listCollections` | Partial | Cursor-shaped collection metadata subset for fixture discovery; `options` reports validation, capped, collation, and view options; there is no `system.views` collection |
| `drop` | Partial | A missing collection is not an error, as on MongoDB 7.0 |
| `dropDatabase` | Partial | Database-scoped cleanup subset |
| `update` | Partial | Failing statements are reported in `writeErrors`; ordered stops at the first, unordered continues. Supports the operator set listed under Update Semantics with positional and `arrayFilters` paths; aggregation-pipeline updates support MongoDB's update-stage allowlist with the expression subset below; `let` and the statement's `c` constants are variables |
| `delete` | Supported | `limit` 0/1; failing statements are reported in `writeErrors`; `let` |
| `bulkWrite` | Partial | The command, not the driver's `MongoCollection.bulkWrite`, which sends `insert`/`update`/`delete` and works in both modes. Ordered mode only (`ordered=true`); supports `insertOne/updateOne/updateMany/deleteOne/deleteMany/replaceOne` and stops on first write error |
| `clientBulkWrite` | Partial | UTF importer subset rewrites ordered single-namespace models to `bulkWrite`; mixed namespaces, `ordered=false`, and `verboseResults=true` are deterministic unsupported paths |
| `count` | Partial | Alias path routed through `countDocuments` semantics in the test-backend profile; `let` is rejected (40415), as on MongoDB 7.0 |
| `countDocuments` | Partial | Filter + skip/limit + hint/readConcern; collation subset applied to filter comparison |
| `runCommand` | Partial | UTF importer subset supports `ping`, `buildInfo`, `listIndexes`, `listCollections`, `count`, `distinct`, `drop`, `dropDatabase`; other command names fail with deterministic unsupported reasons |
| `replaceOne` | Partial | Rewrites to single replacement `update` path (`multi=false`) |
| `findAndModify` | Partial | Selects and writes one document atomically under the collection lock; `sort` orders like `find`, `fields` projects like `find` (also with `remove: true`); `let` |
| `findOneAndUpdate` | Partial | Rewrites to `findAndModify`; supports operator and expression-based pipeline updates, `arrayFilters`, and the `find` projections |
| `findOneAndReplace` | Partial | Rewrites to `findAndModify`; replacement updates only; supports the `find` projections |
| `commitTransaction`, `abortTransaction` | Supported | Session/txn envelope supported |
| `listDatabases` | Partial | `databases`/`totalSize`/`nameOnly`; `filter` is top-level equality only; `sizeOnDisk` is the logical BSON size (no disk); admin/local/config are not synthesized |
| `create` | Partial | Explicit creation, `NamespaceExists` (48) when the collection exists with other options. `validator`, `validationLevel`, and `validationAction` are stored and enforced (see Document Validation). Ignored options: `storageEngine`, `indexOptionDefaults`, `autoIndexId`, `changeStreamPreAndPostImages`, `recordPreImages`. `viewOn`/`pipeline` create a view, `capped`/`size`/`max` a capped collection, and `collation` sets the default for its commands and indexes. Rejected (`NotImplemented`): `timeseries`, `clusteredIndex`, `encryptedFields`, `expireAfterSeconds` |
| `dropIndexes` | Supported | `index` as name, `"*"`, name array, or key document; `_id_` rejected (`InvalidOptions`); unknown index `IndexNotFound` (27) |
| `renameCollection` | Partial | `dropTarget` and cross-database moves; `NamespaceExists`/`NamespaceNotFound`; open change streams do not see the rename |
| `collMod` | Partial | `index.{name\|keyPattern}.expireAfterSeconds` changes TTL behaviour immediately (integer or `"off"`; index must already be TTL). `validator`, `validationLevel`, and `validationAction` change document validation, `viewOn` and `pipeline` a view, `cappedSize` and `cappedMax` a capped collection. `index.hidden`, `changeStreamPreAndPostImages`, `recordPreImages` are accepted and ignored; every other option is rejected (`NotImplemented`) |
| `dbStats`, `collStats`, `$collStats` | Partial | Counts exact; sizes derive from the BSON size of live documents, `storageSize` mirrors `size`, index sizes are 0. `$collStats` supports `count`/`storageStats` and may be followed by other stages |
| `serverStatus`, `hostInfo`, `connectionStatus` | Partial | `serverStatus`: host/version/process/pid/uptime/localTime/`connections` (fixed `current: 1`); `connectionStatus`: empty `authInfo` |
| `explain` | Partial | `find`/`aggregate`/`count`/`distinct`/`update`/`delete`/`findAndModify`, any verbosity. Plans are always `COLLSCAN` (indexes are never scanned); `executionStats` runs read commands for `nReturned`/`totalDocsExamined`; write commands (and `$out`/`$merge`) are not executed and only report `nWouldModify`/`nWouldDelete` |
| `replSetGetStatus` | Partial | Single-node replica-set profile: one `PRIMARY` member; standalone: `NoReplicationEnabled` (76) |
| `endSessions`, `killSessions`, `killAllSessions`, `refreshSessions` | Partial | Aborts the in-flight transaction of the affected sessions; sessions are not otherwise tracked, `killAllSessionsByPattern` is unsupported |
| `aggregate: 1` (`$documents`, `$currentOp`, `$listLocalSessions`, `$listSessions`), `killOp` | Partial | `$documents` runs its pipeline; the others always return an empty result (`inprog: []`); other first stages fail with `InvalidNamespace` (73); `killOp` acknowledges without effect |

## Query Operators

Implemented operators:
- Equality/comparison: `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`
- Set/membership: `$in`, `$nin`
- Existence/type: `$exists`, `$type` (alias, code, or an array of them)
- Array: `$size`, `$elemMatch`, `$all`
- Numeric and bitwise: `$mod`, `$bitsAllSet`, `$bitsAnySet`, `$bitsAllClear`, `$bitsAnyClear`
- Regex: `$regex` + `$options`, pattern literals
- Logical: `$and`, `$or`, `$nor`, field-level `$not`
- Expression: top-level `$expr` with the aggregation expression set
- Annotation: top-level `$comment` (ignored)
- Schema: `$jsonSchema` with every keyword the server accepts except `encrypt` and `encryptMetadata`; unknown keywords fail with the server's codes

A filter is checked before any document is read: an unknown operator or a malformed operand fails with `BadValue` even on an empty or missing collection. Known operators that are not implemented (`$where`, `$text`, `$near`, `$nearSphere`, `$geoWithin`, `$geoIntersects`) fail with `NotImplemented`.

Documents and arrays compare as whole values in BSON order, so `{o: {a: 1, b: 2}}` does not match a stored `{b: 2, a: 1}`. Range operators match only values of the operand's type.

Equality, `$in`/`$nin`, array membership, and `$elemMatch` compare int/long/double/decimal by numeric value. `$nin` containing `null` excludes documents missing the field. `$elemMatch` applies `$and`/`$or`/`$nor` to a single element.
- Positional dotted paths: array-index path resolution (for example `items.0.sku`); `$expr` field paths follow aggregation semantics, so `$metrics.0` does not index an array

`$expr` evaluates with the aggregation expression evaluator, so every expression listed under Aggregation Stages works inside it (for example `$in`, `$size`, `$arrayElemAt`, `$filter`, `$let`, `$regexMatch`). Comparisons follow BSON type order (a string sorts above any number, a missing field compares as `null`), and truthiness follows aggregation rules (an empty string is true).

Not implemented:
- advanced collation features beyond `locale`/`strength`/`caseLevel`

## Document Validation

- `create` and `collMod` accept `validator`, `validationLevel` (`strict`, `moderate`, `off`), and `validationAction` (`error`, `warn`). `collMod` keeps the options it is not given; `validator: {}` removes the validator.
- Checked writes: `insert`, `update` (operators, replacement, pipeline, upsert), `findAndModify` and its aliases, `bulkWrite`, `$out`, and `$merge`, inside transactions too. `bypassDocumentValidation: true` skips the check.
- A rejected `insert`, `update`, or `bulkWrite` statement reports code 121 in `writeErrors`; `findAndModify` and `aggregate` fail with `DocumentValidationFailure` (121). A multi-document update keeps the documents updated before the rejected one.
- `errInfo` has `failingDocumentId` and `details` with `operatorName`; for `$jsonSchema` the failing keywords and properties are listed, without the server's `reason`, `consideredValue`, and `description`.
- `validationAction: "warn"` lets the write through and logs nothing.
- A validator is checked when it is set. What the query matcher cannot evaluate is rejected as `NotImplemented` (238), not ignored: geo operators, POSIX classes in regular expressions, and unsupported aggregation expressions in `$expr`.
- The validator is kept by `renameCollection`, snapshots, and `mongodump`-layout export/import.
- When `collMod` changes a validator while a transaction is open, the commit fails with `WriteConflict` (112) if a document the transaction wrote no longer passes. A rejected write does not abort the transaction as it does on the server.

## Aggregation Stages

Implemented stages:
- `$match`
- `$project` (dotted and nested forms, through arrays)
- `$group` with `$sum`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$push`, `$addToSet`, `$mergeObjects`, `$percentile`, `$median`, `$firstN`, `$lastN`, `$minN`, `$maxN`, `$top`, `$bottom`, `$topN`, `$bottomN`, `$count`, `$stdDevPop`, and `$stdDevSamp`
- `$sort`
- `$limit`, `$skip`
- `$unwind` (including `includeArrayIndex`)
- `$count`
- `$addFields` and `$set` (nested documents merge, paths map over arrays)
- `$unset` (string or array)
- `$bucket`, `$bucketAuto` (all `granularity` series)
- `$sample`
- `$redact`
- `$densify`, `$fill`
- `$documents` (first stage, also with `aggregate: 1`)
- `$collStats`, `$indexStats` (first stage; `$indexStats` access counters are always 0)
- `$sortByCount`
- `$replaceRoot`
- `$replaceWith` (alias-style root replacement subset)
- `$facet`
- `$lookup` (`localField`/`foreignField`, `let` + `pipeline`, or both)
- `$unionWith`
- `$graphLookup` (including `maxDepth`, `depthField`, and `restrictSearchWithMatch`)
- `$setWindowFields` with `partitionBy`, `sortBy`, the `$group` accumulators over `documents` and `range` windows (with `unit`), `$shift`, `$documentNumber`, `$rank`, `$denseRank`, `$locf`, and `$linearFill`
- `$out` (terminal; collection name or `{db, coll}`)
- `$merge` (terminal; `into`, `on`, `let`, `whenMatched`, `whenNotMatched`; `on` fields other than `_id` need a unique index)

Not implemented or partial:
- unsupported stages return deterministic fail-fast
- expression support includes field references, `$literal`, `$cond`, `$ifNull`, `$switch`, `$type`, comparisons, logical operators, `$min`/`$max`, `$mergeObjects`, `$$NOW`, `$$CLUSTER_TIME`, `$$ROOT`, `$$CURRENT`, and `$$REMOVE`, plus:
  - variables: `$let`, and `$map`/`$filter`/`$reduce` with `$$this`, `$$value`, and `as` names; scopes nest and inner names shadow outer ones. An undefined user variable fails with `Use of undefined variable` (BadValue, not the server's code 17276)
  - arrays: `$filter` (`limit`), `$map`, `$reduce`, `$arrayElemAt` (negative index), `$first`, `$last`, `$in`, `$indexOfArray`, `$slice` (2 and 3 arguments), `$reverseArray`, `$concatArrays`, `$isArray`, `$range`, `$zip` (`useLongestLength`, `defaults`), `$arrayToObject`, `$objectToArray`, `$anyElementTrue`, `$allElementsTrue`, `$sortArray`, `$size`
  - sets: `$setUnion`, `$setIntersection`, `$setDifference`, `$setEquals`, `$setIsSubset` (results keep first-seen order)
  - arithmetic: `$add`, `$subtract`, `$multiply`, `$divide`, `$abs`, `$ceil`, `$floor`, `$round` (half to even), `$trunc`, `$mod`, `$pow`, `$sqrt`, `$exp`, `$ln`, `$log`, `$log10`, and the array forms of `$sum`, `$avg`, `$stdDevPop`, `$stdDevSamp`; the result takes the widest operand type (int, long, double, decimal), and `$add`/`$subtract` accept dates; `$pow`, `$exp`, `$ln`, and `$log` of decimals may carry fewer digits than the server
  - conversion: `$toInt`, `$toLong`, `$toDouble`, `$toDecimal`, `$toBool`, `$toObjectId`, `$toDate`, `$toString`, `$convert` (`onError`, `onNull`, string or numeric `to`), `$isNumber`; a double becomes a decimal with 15 significant digits (`2.5` becomes `2.50000000000000`), in `$toDecimal` and in mixed arithmetic
  - strings: `$concat`, `$toLower`, `$toUpper`, `$substrCP`, `$substr`/`$substrBytes` (UTF-8 byte offsets; an offset inside a multi-byte character fails), `$split`, `$strLenCP`, `$strLenBytes`, `$trim`/`$ltrim`/`$rtrim` (`chars`), `$indexOfCP`, `$indexOfBytes`, `$strcasecmp` (ASCII case folding), `$replaceOne`, `$replaceAll`, `$regexMatch`/`$regexFind`/`$regexFindAll` (options `i`, `m`, `s`, `x`; Java regex syntax)
  - dates: `$dateTrunc`, `$dateToString` (format specifiers, `onNull`), date parts (`$year` … `$millisecond`, ISO week parts), `$dateAdd`, `$dateSubtract`, `$dateDiff` (`timezone`, `startOfWeek`), `$dateFromParts` (calendar and ISO week forms; out-of-range parts carry), `$dateToParts` (`iso8601`), `$dateFromString` (`format` with `%Y %m %d %H %M %S %L %j %z %Z %%`, default ISO-8601 forms, `timezone`, `onError`, `onNull`)
  - objects: `$getField`, `$setField`, `$unsetField`
- field paths traverse arrays like the server: `$items.price` over an array of documents yields the array of each element's `price`
- `$dateDiff` counts hour, minute, and second boundaries on local wall-clock time in the given timezone
- date expressions accept IANA zones and `+HH`, `+HHMM`, `+HH:MM` offsets; `$isoWeekYear` returns a long, other date parts an int
- `$dateTrunc` supports millisecond through year units, `binSize`, and `startOfWeek` in any timezone
- `$$NOW` and `$$CLUSTER_TIME` hold one value per command, including every document of a pipeline update; `$$CLUSTER_TIME` is a `Timestamp` derived from that value
- `$group` keys compare numbers by value and keep the first value's BSON type
- `$percentile`/`$median` accept `method: "approximate"` and return an input value
- window functions `$derivative`, `$integral`, `$expMovingAvg`, `$covariancePop`, and `$covarianceSamp` are deterministic unsupported paths
- `$group` and `$addToSet` results keep first-seen order; the server's order is unspecified
- most invalid stage arguments fail with `BadValue` (2) where the server has a code of its own
- `bypassDocumentValidation` for aggregate is excluded from current differential corpus

## Update Semantics

Supported:
- operator updates: `$set`, `$setOnInsert`, `$inc`, `$mul`, `$min`, `$max`, `$unset`, `$rename`, `$currentDate`, `$addToSet`, `$push` (`$each`/`$position`/`$sort`/`$slice`), `$pull`, `$pullAll`, `$pop`, `$bit`
- paths, for every operator except `$rename` (which rejects them, as on the server): positional `$` (index from the query predicate the server would pick), `$[]`, `$[identifier]` with `arrayFilters` (nested, several identifiers, `$and`/`$or`), and array indexes with null padding
- conflicting paths, changes of `_id`, and paths through scalars are rejected; new fields are added in the server's order
- update pipeline stages: `$addFields`/`$set`, `$project`/`$unset`, and `$replaceRoot`/`$replaceWith`
- update pipeline expressions: the aggregation expression set listed under Aggregation Stages
- replacement updates (with `multi=false`)
- upsert for operator and replacement forms; fields come from equality, `$eq`, `$and`, and single-element `$in`/`$all`/`$or` conditions, `_id` first and the others in query order (the server does not define theirs)
- same update constraints apply to `bulkWrite` update/replace operations

Not supported:
- update operators outside the supported set
- update pipeline stages outside MongoDB's update-stage allowlist
- aggregation expressions outside the listed subset
- replacement updates with `multi=true`

Different from the server:
- an update with `multi=true` that fails on one document leaves every document unchanged; the server keeps the ones it had already updated

## R3 Query/Update Corpus Exclusions

The R3 failure-ledger runner currently treats the following UTF cases as unsupported and excludes them from
differential parity counts:

- unordered `bulkWrite` (`ordered=false`)
- `clientBulkWrite` with mixed namespaces, `ordered=false`, or `verboseResults=true`
- dot/dollar insert payload forms outside the deterministic insert subset; dollar-prefixed subfields under `_id` fail with `code=52`
- `runCommand` command names outside the imported subset (`ping`, `buildInfo`, `listIndexes`, `listCollections`, `count`, `distinct`, `drop`, `dropDatabase`)
- update pipeline forms outside the supported stage/expression subsets listed above
- replacement updates requested with `multi=true`

## UTF Import Profiles

Supported importer profiles:
- `strict` (default): deterministic mode; `failPoint` remains policy-excluded and `targetedFailPoint` remains unsupported.
- `compat`: allows safe failpoint-disable subset (`mode: off` or `mode.times <= 0`) and maps those operations to deterministic no-op commands.

In `compat` profile:
- unsupported failpoint modes remain explicit unsupported cases
- scorecard/ledger artifacts should be interpreted together with profile metadata

## Index Semantics

Supported metadata paths:
- `unique`
- `sparse`
- `partialFilterExpression`
- `collation` metadata
- `expireAfterSeconds` metadata
- tier-0 TTL pruning for single-field non-partial TTL indexes
- unique keys compare numbers by value (`1`, `1L`, `1.0` collide)
- unique keys on array paths are multikey: each array element (or each element's sub-path, e.g. `items.key`) is a separate key, numeric segments (`items.0.key`) address a position, a value repeated within one document is allowed, and an element without the sub-path keys as `null` (skipped by `sparse`)

Current limitations:
- collation runtime semantics are subset-only (`locale`/`strength`/`caseLevel`)
- TTL runtime behavior is lazy, in-process, and limited to date-like values on single-field non-partial indexes
- an empty array keys as `null` in unique indexes (MongoDB uses `undefined`), so `tags: []` also collides with a missing or `null` `tags`
- compound unique indexes over two array fields are not rejected with `cannot index parallel arrays` (171); every element combination is checked as a key instead

## Transactions

Supported:
- session + transaction envelope validation (`lsid`, `txnNumber`, `autocommit=false`)
- start/commit/abort flow
- namespace-aware commit merge for transaction writes
- expected transaction error labels for no-such-transaction cases
- deterministic retry replay behavior for duplicate commit/abort paths (including `UnknownTransactionCommitResult` and `TransientTransactionError` label contracts by failure type)
- committing a transaction whose document changed outside its snapshot fails with `WriteConflict` (112) and the `TransientTransactionError` label, so driver `withTransaction` retries it

Current scope:
- single in-memory process semantics
- no distributed transaction behavior

## Change Streams

Supported:
- `$changeStream` as the first aggregate stage on a collection (`aggregate: "<coll>"`), a database (`aggregate: 1`), or the cluster (`admin` + `allChangesForCluster: true`)
- events for `insert`, `update`, `replace`, `delete`, including upserts, TTL expiry deletes, and committed transactions (aborted transactions emit nothing)
- `fullDocument`: `default`, `updateLookup`, `whenAvailable`, `required`
- `resumeAfter`, `startAfter`, `startAtOperationTime`, and `postBatchResumeToken` on every batch
- trailing pipeline stages run on event documents through the aggregation engine (`$match` on `ns.coll`, `$project`, ...)
- `ChangeStreamHistoryLost` (`code=286`) when resuming from a position the bounded in-memory journal (100,000 events) has dropped

Current scope:
- `updateLookup` returns the post-image recorded with the event, not a fresh read at delivery time
- `updateDescription.updatedFields`/`removedFields` are top-level field names, not dotted paths; `truncatedArrays` is always empty
- no `drop`, `rename`, `dropDatabase`, or `invalidate` events
- `fullDocumentBeforeChange` other than `off` is not supported
- resume tokens are only meaningful to the server instance that issued them

## Deployment Profiles

Supported runtime profiles:
- `standalone` (default): classic direct standalone semantics
- `singleNodeReplicaSet`: single-process replica-set semantic contract for driver/framework compatibility

`singleNodeReplicaSet` profile contract:
- URI includes `replicaSet=<name>`
- `hello`/`isMaster` include deterministic replica-set topology fields
- read preference: `primary`, `primaryPreferred`, `secondaryPreferred`, and `nearest` are served by the single primary; `secondary` fails deterministically
- constrained concern subset:
  - writeConcern: `w=1` or `w="majority"` (with validated `wtimeout`)
  - readConcern levels: `local`, `majority`, `snapshot`

Not in scope for this profile:
- elections/step-down
- replication lag simulation
- multi-node member state transitions

## State Snapshots and Files

`{jongodbState: <action>}` (jongodb-specific, any database):
- `save` / `restore` / `drop` with `name` — in-memory snapshots of every database; `list` returns their names
- `export` / `import` with `path` — the whole state as a `mongodump` directory (`<db>/<coll>.bson` + `.metadata.json`); `mongodump --gzip` output loads, and `mongorestore` accepts an export with its index options
- restores replace all data and surface to change streams as per-document events; open transactions are not aborted
- `admin`/`local`/`config` are skipped both ways, `system.*` on import

Startup and shutdown:
- launcher: `--load=<dir>` loads a dump at start; `--persist=<dir>` loads it when present and exports on shutdown
- `org.jongodb.spring.embedded.JongodbEmbeddedInitializer` runs the server inside an application's own JVM on a fixed port (default `127.0.0.1:27017`, `singleNodeReplicaSet`), loading `jongodb.embedded.load-path`/`persist-path` before any bean is created and pointing each `jongodb.embedded.uri-properties` entry (`name[:database]`) at it; registered in `META-INF/spring.factories` and inert unless `jongodb.embedded.enabled=true`

## Error Contract

Known deterministic error classes:
- unknown command: `CommandNotFound` (`code=59`)
- validation failures: `BadValue` / `TypeMismatch` (`code=14`)
- parse parity failures: `FailedToParse` (`code=9`)
- invalid dollar-prefixed `_id` subfields: `DollarPrefixedFieldName` (`code=52`)
- missing namespace on cleanup commands: `NamespaceNotFound` (`code=26`)
- duplicate index/key: `DuplicateKey` (`code=11000`)
- cursor lifecycle: `CursorNotFound` (`code=43`)
- transaction state: `NoSuchTransaction` (`code=251`)

Unsupported feature paths are being standardized to:
- `codeName=NotImplemented` (`code=238`)
- `errorLabels=["UnsupportedFeature"]`

This path is implemented for major query/aggregation unsupported branches and is being expanded.
