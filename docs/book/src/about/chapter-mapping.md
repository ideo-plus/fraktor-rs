# How this book follows the Pekko docs

This page is a proposal. The owner decides how far to go after reviewing the prototype.

## Source

The Pekko documentation lives in `docs/src/main/paradox/` at the tag `v2.0.0`
(<https://github.com/apache/pekko/tree/v2.0.0/docs/src/main/paradox>).
Its top page, `index.md`, lists these parts in this order:

| Pekko part (`index.md`) | Pekko file | In this book |
|---|---|---|
| Security Announcements | `security/index.md` | Left out. fraktor-rs has no releases yet. |
| Release Notes | `release-notes/index.md` | Left out until fraktor-rs has releases. |
| Getting Started Guide | `typed/guide/index.md` | Kept as a part. |
| General Concepts | `general/index.md` | Kept. Remoting and the Java memory model chapters are left out. |
| Actors | `typed/index.md` | Kept, chapter for chapter. "Handling responses with Scala 3" is left out. |
| Cluster | `typed/index-cluster.md` | Left out. fraktor-rs has no cluster module. |
| Persistence (Event Sourcing) | `typed/index-persistence.md` | Left out. No persistence module. |
| Persistence (Durable State) | `typed/index-persistence-durable-state.md` | Left out. No persistence module. |
| Streams | `stream/index.md` | Left out. No streams module. |
| Discovery | `discovery/index.md` | Left out. No discovery module. |
| Utilities | `index-utilities.md` | Kept. |
| Other Pekko modules | `common/other-modules.md` | Left out. |
| Package, Deploy and Run | `additional/deploy.md` | Left out until there is a release process. |
| Project Information | `project/index.md` | Kept, with fraktor-rs's own pages (differences from Pekko, license). |
| Classic Actors and Utilities | `index-classic.md` | Kept as "Classic APIs". |
| Migration Guides | `migration/index.md` | Left out. |

A part comes back when fraktor-rs gains the module it describes.

## Rules for each chapter

- A chapter keeps the Pekko title, the Pekko section order and the Pekko anchors, so a link into the Pekko docs can be rewritten to this book by changing the base URL.
- The text is in English. Text copied, translated or adapted from Pekko carries a notice at the top of the page, naming the source file and the tag, and saying it was modified. It stays under the Apache License 2.0 with the repository's `NOTICE`.
- Scala and Java tabs become one Rust example.
- Code comes only from files that `cargo test` runs, through `\{{#include file.rs:anchor}}`. The anchors use the Pekko snippet names with `_` instead of `-` (`#actor-ask` becomes `actor_ask`).
- Where fraktor-rs does not have the API a section describes, the section says so and either shows the nearest existing API, saying which one, or is left out. The book does not describe APIs that do not exist.
- The Pekko diagrams (`typed/images/*.png`) are not copied yet. Copying them needs the same notice as the text.
- `@apidoc`, `@scaladoc` and `@javadoc` links become links to the rustdoc pages under `api/`.
- `@@dependency` blocks become the `Cargo.toml` lines for the crate.

## Order of work

1. Actors (`typed/index.md`), because the typed and classic actor crates are where the port is furthest along.
2. General Concepts, which the Actors chapters link to.
3. Utilities and Classic APIs.
4. Getting Started Guide and Project Information.
