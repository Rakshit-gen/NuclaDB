# Governance

NuclaDB has one maintainer, [@Rakshit-gen](https://github.com/Rakshit-gen),
who reviews and merges changes, cuts releases, and makes the final call on
design questions.

## How changes land

- Every change to `main` goes through a pull request. Direct pushes are
  blocked.
- The tests, Python and TypeScript client tests on Linux and macOS, and
  the cluster fault test must pass before a merge.
- Big or breaking changes (storage format, wire protocol, public API)
  start as an issue so the design is agreed before code is written.

## Releases

Releases are tags on `main`. The release workflow runs the tests and
govulncheck first, then builds, signs and publishes. The version follows
semver; until 1.0, a minor release may break compatibility, and
CHANGELOG.md says how.

## Becoming a maintainer

Someone with a record of good reviews and contributions may be invited to
become a maintainer. With more than one maintainer, decisions are made by
consensus, and this file will be updated to say how disagreements are
settled.
