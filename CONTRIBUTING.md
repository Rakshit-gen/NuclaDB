# Contributing

Thanks for helping. Bug reports, fixes, docs and benchmarks are all
welcome.

Security problems: don't open an issue, see [SECURITY.md](SECURITY.md).

## Before you start

For anything bigger than a small fix, open an issue first and say what
you plan to change. That avoids work on something that won't be merged,
and catches overlap with work already in progress.

## Setup

You need Go (the version in `go.mod`; `go` downloads it for you). The
Python client needs Python 3.9 or later, the TypeScript client Node 18 or
later.

```sh
git clone https://github.com/Rakshit-gen/NuclaDB && cd NuclaDB
go build ./...
go test -race ./...
```

Other checks CI runs:

```sh
gofmt -l .                                     # prints nothing when formatted
go vet ./...
go run golang.org/x/vuln/cmd/govulncheck@v1.10.0 ./...
pip install ./clients/python 'mcp>=2.3,<3' && python clients/python/tests/smoke_test.py
cd clients/typescript && npm ci && npm test
```

Fuzz targets live next to the code (`go test -fuzz FuzzDecodePayload
./internal/storage/wal`, and others in `internal/engine`). If you
regenerate the protobuf code, use `scripts/gen-proto.sh`.

## Pull requests

- Keep one change per pull request, with a test that fails without it.
- Explain what changed and why, and how you tested it. Performance claims
  need numbers and how they were measured.
- Add a line to CHANGELOG.md under Unreleased for anything users notice.
- Update docs when behaviour or flags change.
- CI must pass. All review threads must be resolved before merging.

By contributing, you agree your work is released under the [MIT
License](LICENSE).
