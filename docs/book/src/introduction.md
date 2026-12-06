# Introduction

fraktor-rs is a Rust port of the actor parts of [Apache Pekko](https://pekko.apache.org/) v2.0.0.
This book follows the structure of the
[Pekko documentation](https://github.com/apache/pekko/tree/v2.0.0/docs/src/main/paradox)
and describes how each topic looks in fraktor-rs.

This is a prototype. Only the
[Interaction Patterns](typed/interaction-patterns.md) chapter has text, and only its two `ask` sections.
The other entries in the table of contents are placeholders.
[How this book follows the Pekko docs](about/chapter-mapping.md) explains how they map onto the Pekko chapters.

## Code examples

The code in this book is not written into the pages.
Each example is taken, with mdBook's `\{{#include}}`, from a source file that `cargo test` runs.
An example that no longer compiles or no longer behaves as the text says makes that test fail.

## API reference

The API reference is the `rustdoc` output of the crates.
The text links to it under `api/` on this site, which `docs/book/build.sh` fills with `cargo doc --no-deps`
(for example [`fraktor_actor_kernel`](api/fraktor_actor_kernel/index.html)).

## License

The pages that translate or adapt Pekko's documentation say so at the top.
Pekko's documentation is licensed under the Apache License, Version 2.0.
See `LICENSE-APACHE` and `NOTICE` at the root of the repository.
