# Release Checklist

Status date: 2026-12-17

## R3 Certification Sign-Off

- [x] Official suite sharded run on the release-candidate commit completed with zero mismatch/error.
  - run id: `25603109902` (commit `b44be73`, `total=1292`, `mismatch=0`, `error=0`, strict gate)
- [x] R3 failure ledger run on the release-candidate commit completed with `failureCount=0`.
  - run id: `25603109886` (commit `b44be73`)
- [x] External canary certification completed for 3 projects with rollback success.
  - latest success run id: `25603109900` (commit `b44be73`, `projectCount=3`, `canaryFail=0`, `rollbackSuccess=3`)
- [x] Complex-query certification gate completed on `main` with no supported-subset regressions.
  - workflow: `.github/workflows/complex-query-certification.yml`
  - run id: `25603109905` (pack `complex-query-pack-v3`, `mismatchCount=0`, `unsupportedByPolicyCount=0`)
- [ ] Scheduled release-readiness streak threshold (`readiness_min_streak=3`) is satisfied on `main`.
  - latest run id: `25603109886`
  - counters: `officialZeroMismatchStreak=0`, `r3LedgerZeroFailureStreak=1`
  - readiness: `satisfied=false`
  - note: scheduled-history streak still reflects failures before the `b44be73` gate fix; manual release-candidate gates above are clean.
- [x] Support boundary documents are updated.
  - `docs/SUPPORT_MATRIX.md`
  - `docs/COMPATIBILITY_SCORECARD.md`
- [x] README certification snapshot is updated and links current release-candidate evidence docs.

## Current Release-Line Notes

- Latest Java release tag: `v0.1.9` (run `25603328584`, commit `46ddb9b`).
- Latest Node adapter tag: `node-v0.1.4` (run `22379340586`, commit `868bbc7`).
- Latest compatibility certification snapshot: commit `b44be73` (runs `25603109902`, `25603109886`, `25603109905`, `25603109900`).
- `v0.1.11` release-candidate gates (2026-11-12, commit `51951e0`): CI Test Suite `43211389832`, Official Suite Sharded `43211405860`, R3 Failure Ledger `43211412878`, Complex Query Certification `43211384876`, R3 External Canary `43212987277` — all green.
- `v0.1.12` release-candidate gates (2026-11-27, commit `5312333`): CI Test Suite `45926398512`, Official Suite Sharded `45938088753`, R3 Failure Ledger `45938092111`, Complex Query Certification `45926398463`, R3 External Canary `45938095464` — all green.
- `v0.1.13` release-candidate gates (2026-11-27, commit `beebf96`): CI Test Suite `45940646635`, Official Suite Sharded `45940659093`, R3 Failure Ledger `45940661934`, Complex Query Certification `45940646653`, R3 External Canary `45940664997` — all green.
- `v0.1.14` release-candidate gates (2026-12-17, commit `366dfe9`): CI Test Suite `49950337844`, Official Suite Sharded `49950342064` (strict, `total=1294`, `mismatch=0`), R3 Failure Ledger `49950347622`, Complex Query Certification `49950354823`, R3 External Canary `49950351424` — all green.
- Next Java tag candidate: `v0.1.15`; regenerate certification artifacts against the release-candidate commit, not reuse historical tag evidence.

## Tagging Gate

Before creating a release tag:

1. Confirm `CI Test Suite` is green on the release candidate commit.
2. Re-run certification workflows (Official Suite Sharded, R3 Failure Ledger, R3 External Canary, Complex Query Certification) on the release candidate commit.
3. Confirm that `docs/COMPATIBILITY_SCORECARD.md` metrics still match artifacts.
4. Confirm no open P1/P2 compatibility regressions remain.
5. Push the release tag (`git tag -a vX.Y.Z <commit> -m "jongodb X.Y.Z"` then `git push origin vX.Y.Z`).
6. Confirm `.github/workflows/maven-central-release.yml` completed and a GitHub Release exists for the tag.

## Node Adapter Release Gate (Draft)

Use this when publishing `@jongodb/memory-server`:

1. Confirm `Node Adapter Release` workflow verify job is green.
2. Confirm package version is set explicitly (`vX.Y.Z` shared release tag, `node-vX.Y.Z` node-only tag, or manual input).
3. Confirm version bump rationale aligns with `docs/NODE_SEMVER_POLICY.md` (patch/minor/major classification).
4. Confirm that each of the four npm packages trusts `midagedev/jongodb` with the workflow file `npm-node-release.yml`
   (`npm trust list <package>`). Publishing uses this trust and no token.
5. Confirm GraalVM native-image is available in workflow runners (linux, macOS, windows) for binary jobs.
6. Confirm platform binary packages publish first:
   - `@jongodb/memory-server-bin-linux-x64-gnu`
   - `@jongodb/memory-server-bin-darwin-arm64`
   - `@jongodb/memory-server-bin-win32-x64`
7. Confirm core package publishes after binaries with synced optional dependency versions.
8. For manual workflow runs, never set `publish=true` with empty `version` (workflow blocks this).
9. Confirm workflow packs tarball artifacts first (binary/core) and publishes from those packed files.
10. Confirm staged binary package metadata contains refreshed `jongodb.sha256` checksum before publish.
11. Confirm GitHub Artifact Attestations are generated for packed tarballs (`actions/attest-build-provenance`).
12. Run `npm publish --dry-run` and review package contents.
13. Publish and verify npm registry visibility.
14. Update README usage examples with the released package version.

## Node Canary Channel Gate (Draft)

Use this when validating `@jongodb/memory-server` canary automation:

1. Confirm `Node Adapter Canary Release` workflow is configured on `main` push and `workflow_dispatch`.
2. Confirm generated version format includes canary suffix (`<base>-canary.<UTC timestamp>.<short sha>`).
3. Confirm workflow packs the npm tarball, attests it (`actions/attest-build-provenance`), then publishes from that tarball.
4. Confirm publish uses npm dist-tag `canary` (never `latest`).
5. Confirm dry-run path works without publish credentials (`publish=false` in manual run).

## Release History

| Version | Date (UTC) | Commit | Maven | GitHub Actions |
| --- | --- | --- | --- | --- |
| `0.1.9` | `2026-05-09` | `46ddb9b` | `io.github.midagedev:jongodb:0.1.9` | run `25603328584` |
| `0.1.8` | `2026-03-31` | `7b8ef1f` | `io.github.midagedev:jongodb:0.1.8` | run `23785415137` |
| `0.1.7` | `2026-03-05` | `b7c4a13` | `io.github.midagedev:jongodb:0.1.7` | run `22723048147` |
| `0.1.6` | `2026-03-01` | `12a259c` | `io.github.midagedev:jongodb:0.1.6` | run `22541258962` |
| `0.1.5` | `2026-02-25` | `868bbc7` | `io.github.midagedev:jongodb:0.1.5` | run `22379241855` |
| `0.1.4` | `2026-02-24` | `e6f6bbf` | `io.github.midagedev:jongodb:0.1.4` | run `22355417610` |
| `0.1.3` | `2026-02-24` | `61cfa03` | `io.github.midagedev:jongodb:0.1.3` | run `22341381717` |
| `0.1.2` | `2026-02-24` | `2ace4a4` | `io.github.midagedev:jongodb:0.1.2` | run `22338690663` |
| `0.1.1` | `2026-02-24` | `f4a8bbb` | `io.github.midagedev:jongodb:0.1.1` | run `22335420545` |
| `0.1.0` | `2026-02-24` | `df774da` | `io.github.midagedev:jongodb:0.1.0` | run `22334177236` |
