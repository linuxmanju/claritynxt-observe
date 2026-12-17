# Contributing to ClarityNxt Observe

Thank you for helping. This project is maintained by ClarityNxt and developed in the open.

## Ways to contribute
- **Issues:** bugs, performance regressions, feature requests (use the templates).
- **Benchmarks:** reproduce our numbers on your hardware or real logs. Results we don't like are welcome too.
- **Docs:** fixes, tutorials, integration guides.
- **Code:** look for `good first issue` and `help wanted` labels. For larger changes, open an issue or RFC first.

## Developer Certificate of Origin (DCO)
We use the [DCO](https://developercertificate.org/) instead of a CLA. Every commit must be signed off:

```sh
git commit -s -m "fix: handle empty fragments in sealer"
# adds: Signed-off-by: Your Name <you@example.com>
```

By signing off you certify that you wrote the change (or have the right to submit it) and that it is
contributed under the project's Apache License 2.0.

## Development setup
- Go (version in `go.mod`), Docker.
- Build cgo-free: `CGO_ENABLED=0 go build ./...`
- `lance-go` unpacks its native library into the user cache. Make sure `$HOME` or
  `$XDG_CACHE_HOME` is set (or `LANCE_LIB_PATH`) in CI and containers.
- Use Debian- or distroless-based images. Alpine/musl is not supported by lance-go.

## Engineering guardrails (enforced in review)
1. Filtered full-text queries **must** use `WithVectorPrefilter(true)`; the default post-filter drops matches.
2. Never keep an `arrow-go` `String.Value()` beyond the current batch. Clone it before storing it in
   maps or structs (`m[v]++` overwrites stored keys in Go).
3. Set `LANCE_MEM_POOL_SIZE` for index-building components.
4. Version cleanup must keep a grace period (≥ 1 h) for external readers.
5. The Lance data storage version is pinned; changing it requires an RFC and compatibility tests.

## Pull requests
- Keep PRs focused; include tests and, for query or ingest paths, benchmark numbers before and after.
- Run `gofmt`, `go vet` and the test suite before pushing.
- Use Conventional Commit prefixes (`feat:`, `fix:`, `perf:`, `docs:`, `chore:`).
- New source files start with:

```go
// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0
```

## Conduct
Participation is governed by our [Code of Conduct](CODE_OF_CONDUCT.md).
