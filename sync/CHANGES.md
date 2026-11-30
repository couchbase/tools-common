# Changes

## v2.2.0

- Rename `loader.Loader` to `loader.Values`, and `loader.New` to `loader.NewValues`; the old names are deprecated.
- Add `Values.Delete`, which drops a key's cached value and its load in flight.
- Add `loader.Value`, which caches a single value.

## v2.1.0

- Add `batcher`, which groups the items of concurrent calls sharing a key into batches, running one batch per key at a
  time.
- Add `loader`, which caches the value for each key, sharing one load between the concurrent callers for a key.

## v2.0.3

- Upgraded dependencies

## v2.0.2

- Upgraded dependencies

## v2.0.1

- Upgraded dependencies

## v2.0.0

- Moved to `log/slog`

## v1.0.3

- Upgraded dependencies

## v1.0.2

- Upgraded `tools-common/utils` to v2.0.2.

## v1.0.1

- Upgraded `tools-common/utils` to v2.0.1.

## v1.0.0

No functional changes since v0.1.0, bumping all 'tools-common' sub-modules to
v1.0.0.

## v0.1.0

Initial release. See [Is it possible to add a module to a multi-module
repository?](https://github.com/golang/go/wiki/Modules#is-it-possible-to-add-a-module-to-a-multi-module-repository.)
