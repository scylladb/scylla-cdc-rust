# scylla-cdc-rust

Scylla-cdc-rust is a library that enables consuming the
[Scylla Change Data Capture Log](https://docs.scylladb.com/using-scylla/cdc/)
in Rust applications.
The library automatically and transparently handles errors and topology changes
of the underlying Scylla cluster.
Thanks to that, the API allows the user to read the CDC log without having to deeply understand
the internal structure of CDC.

It is recommended to get familiar with the documentation of CDC first,
in order to understand the concept:
<https://docs.scylladb.com/using-scylla/cdc/>

The library was written in pure Rust,
using [Scylla Rust Driver](https://crates.io/crates/scylla)
and [Tokio](https://crates.io/crates/tokio).

## Getting started

The best place to get started with the library is the [tutorial](tutorial.md).
You can also check the [Scylla University lessons](https://university.scylladb.com/courses/scylla-operations/lessons/change-data-capture-cdc/)
to learn more about the CDC.

## Examples

The repository also contains two exemplary applications:

- [Printer](scylla-cdc-printer): prints all changes from CDC log for a selected table.
- [Replicator](scylla-cdc-replicator): replicates a table from one Scylla cluster to another by reading the CDC log.

## Development

`scripts/check-nightly-lints.sh` runs `cargo check` on a pinned nightly toolchain with the unstable rustc lint `non_exhaustive_omitted_patterns`.
With this lint, a `match` that names a variant of a `#[non_exhaustive]` enum of another crate, for example of the Rust Driver, must name every known variant of that enum.
Stable builds, clippy and tests do not need nightly.

The check uses the lowest versions that `Cargo.toml` allows for the direct dependencies, for example the `scylla` bound.
A user of scylla-cdc can resolve a newer driver, but the code can name only the variants of the bound, because a newer name does not compile with an older driver.
So a new driver release does not make the check fail.
When you raise the `scylla` bound, the check fails at each `match` that hides a variant of the new driver, until the code names the variant.

The lint checks only a `match` expression, and only if the match names at least one variant of the enum.
For example, it does not check a match whose only error arm is `Err(_)` or `Err(e)`.
It also does not check `matches!(…)`, `if let`, `while let` or `let … else`.

## Contact

Use the GitHub Issues to report bugs or errors.
You can also join [ScyllaDB-Users Slack channel](http://slack.scylladb.com/) and discuss on `#cdc` channel.

## Useful links

- [Scylla Rust Driver on GitHub](https://github.com/scylladb/scylla-rust-driver)
- [Scylla Docs - Change Data Capture (CDC)](https://docs.scylladb.com/using-scylla/cdc/)
- [Scylla University - Change Data Capture (CDC)](https://university.scylladb.com/courses/scylla-operations/lessons/change-data-capture-cdc/)
- [ScyllaDB YouTube - Change Data Capture in Scylla](https://www.youtube.com/watch?v=392Nbfrq7Dg)
- [ScyllaDB Blog - Using Change Data Capture (CDC) in Scylla](https://www.scylladb.com/2020/07/23/using-change-data-capture-cdc-in-scylla/)
- [scylla-cdc-java - A library for Java](https://github.com/scylladb/scylla-cdc-java)
- [scylla-cdc-go - A library for Go](https://github.com/scylladb/scylla-cdc-go)

## License

The library is licensed under Apache License 2.0.
You may obtain a copy of the License at <http://www.apache.org/licenses/LICENSE-2.0>
or in the LICENSE.txt file in the repository.
