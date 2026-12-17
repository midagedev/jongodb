# Support Matrix

Status date: 2026-07-21

This matrix is a versioned support boundary for integration-test usage.
Source artifact: `build/reports/r2-compatibility/r2-support-manifest.json`.

## Summary

| Status | Count |
| --- | --- |
| Supported | 7 |
| Partial | 7 |
| Unsupported | 0 |

## Feature-Level Matrix

| Feature ID | Category | Status | Note |
| --- | --- | --- | --- |
| `query.eq-ne-compare` | query | Supported | Core comparison operators |
| `query.elemMatch-all-regex` | query | Supported | Array and regex operators |
| `query.expr-subset` | query | Partial | Evaluates with the aggregation expression set (BSON type-order comparisons); operators outside that set fail fast |
| `aggregation.match-project-group` | aggregation | Supported | Tier-1 pipeline stages, analytics accumulators, and `$unwind.includeArrayIndex` |
| `aggregation.lookup-union-facet` | aggregation | Partial | `$lookup`, `$unionWith`, `$facet`, `$graphLookup`, `$bucket`/`$bucketAuto`, `$densify`/`$fill`, `$redact`, `$sample`, `$documents`, `$merge`/`$out`, and `$setWindowFields` with document and range windows; `$derivative`/`$integral`/`$expMovingAvg`/covariance window functions fail fast |
| `aggregation.expression-operators` | aggregation | Partial | Conditional/`$switch`, variables (`$let`/`$map`/`$filter`/`$reduce`), array, set, arithmetic, conversion, string/regex, date, and object operators; `$function`/`$accumulator` and other unlisted operators fail fast |
| `index.unique-sparse-partial` | index | Supported | Unique/sparse/partial |
| `index.collation-metadata` | index | Supported | Collation metadata round-trip |
| `index.collation-semantic` | index | Partial | Subset: locale/strength/caseLevel on query, sort, distinct, update, delete, and unique index checks |
| `index.ttl-runtime-tier0` | index | Partial | Lazy pruning for single-field non-partial TTL indexes with date-like values |
| `transactions-single-session` | transaction | Supported | Session + txn flow with namespace-aware commit merge and deterministic same-`_id` resolution |
| `transactions-retryable-advanced` | transaction | Partial | Deterministic retry contract for commit/abort replay and transaction error-label semantics (`TransientTransactionError`, `UnknownTransactionCommitResult`) within single-process scope |
| `deployment.single-node-replicaset-profile` | deployment | Partial | Optional single-node replica-set semantic profile (replica-set URI/hello shape, primary-only readPreference contract, constrained concern levels) |
| `protocol-unsupported-contract` | protocol | Supported | NotImplemented + UnsupportedFeature labels |

## Operational Notes

- The matrix is intended for test-environment substitution scenarios.
- Unsupported UTF coverage is tracked in `docs/COMPATIBILITY_SCORECARD.md` with reason counts.
- New feature expansion should update both this matrix and `docs/COMPATIBILITY.md`.
