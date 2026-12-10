# Vendored Leader0 Go client

Copied from `clients/go` of the Leader0 monorepo (github.com/aperiodic-io/darkfiber) at
3d5c518f43719852f364c063141b414a773da691, the same commit as the broker image pinned in
`systems/leader0/compose.yaml`. Only the non-test sources, `go.mod`, `go.sum`, `LICENSE`,
`NOTICE` and `README.md` are kept. The module path is still
`github.com/aperiodic-io/precog-core/clients/go`, as at that commit; go.mod points it here
with a `replace`.

The public mirror (github.com/aperiodic-io/leader0-core) was synced only up to 455e135 when
this copy was made, before darkfiber#749. Once the mirror carries 3d5c518f or a release tag,
depend on it instead and delete this directory. The previous dependency,
`github.com/aperiodic-io/precog-client/go` at 2026-12-02, predates #749 and is due to be
deleted.
