# Contributing

## Development Setup

- Java 17+
- Gradle 8+

Run the full test suite before opening a PR:

```bash
gradle test
```

## Contributions made with agents are welcome

Use a coding agent for the code, the issue or the pull request, as much as you
like. Give it this page to read first. The bar is the same as for any other
change: it does what the description says, and the checks in the pull request
checklist were really run.

## Contribution Scope

Useful contribution areas:
- command compatibility gaps
- query/aggregation parity improvements
- test corpus expansion (UTF and differential)
- diagnostics and reproducibility tooling
- documentation quality and precision

## Pull Request Checklist

- tests added or updated for behavior changes
- no breaking behavior change without explicit note
- compatibility impact documented in `docs/COMPATIBILITY.md`
- roadmap impact reflected in `docs/ROADMAP.md` when relevant

## Release Checklist (Maven Central)

- use a non-SNAPSHOT version
- ensure `publishGroup` namespace is registered in Central Publisher Portal
- configure required repository secrets for release workflow
- run `centralRelease` in CI (or locally with the same env vars)
- verify artifact coordinates and signatures after publish

## Style Notes

- prefer small, reviewable commits
- keep error behavior deterministic
- avoid introducing silent fallbacks for unsupported features
- keep language in docs clear and concrete
