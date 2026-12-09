# fraktor-rs

A project that ports the design and semantics of [Apache Pekko](https://pekko.apache.org/) (and of Akka, from which Pekko derives) to Rust. It keeps Pekko v2.0.0's behavior as the reference and runs the actor kernel without the standard library.

English | [日本語](README.ja.md)

[![CI](https://github.com/ideo-plus/fraktor-rs/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/ideo-plus/fraktor-rs/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE-APACHE)
[![Rust: stable](https://img.shields.io/badge/rust-stable-orange.svg)](rust-toolchain.toml)
[![no_std](https://img.shields.io/badge/no__std-kernel-lightgrey.svg)](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute)

> **Development in progress.** The crates are not on crates.io yet (every crate has `publish = false`), and the port is still closing the differences from Pekko listed in [docs/pekko-differences/](docs/pekko-differences/README.md). The kernel builds without `std` (checked against `thumbv7em-none-eabihf` in CI).

## Highlights

- **Follows Pekko v2.0.0 semantics.** Behavior is decided case by case against the Pekko v2.0.0 source, and every place where this port still differs is recorded in [docs/pekko-differences/](docs/pekko-differences/README.md).
- **The actor kernel is `no_std`.** The kernel builds without the standard library and reaches its environment only through ports, so the same code can run on a standard-library host or an embedded target.
- **Port & Adaptor split.** The kernel talks to the outside world through traits in `fraktor-actor-port`. The standard library and Tokio each provide their own adaptor, and the final binary links exactly one of them.
- **Progress is tracked in a ledger.** Each Pekko test class is a node in [ledger/nodes.yaml](ledger/nodes.yaml), so what is ported and what is not is recorded in one place.

## Quickstart

### Requirements

- Rust with the stable toolchain ([rust-toolchain.toml](rust-toolchain.toml) names `stable`)
- Git

### Install

Add the dependencies to `Cargo.toml` from Git. The crates are not published to crates.io.

```toml
[dependencies]
fraktor-actor = { git = "https://github.com/ideo-plus/fraktor-rs" }
fraktor-actor-kernel = { git = "https://github.com/ideo-plus/fraktor-rs" }
```

### Run

```sh
cargo run
```

The program in [Usage](#usage) prints `Hello, pekko!`. It needs nothing beyond a fresh `cargo new` binary crate whose `Cargo.toml` has the two dependencies above.

## Usage

An actor receives a `Message` and answers its sender through `ActorContext`. The code below defines an actor that echoes its message back, sends it one message, and prints the reply. This code is checked in CI as [crates/fraktor-actor/tests/readme_hello_echo.rs](crates/fraktor-actor/tests/readme_hello_echo.rs), where the reply is asserted to be `Hello, pekko!`.

```rust
struct Echo;

impl Actor for Echo {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    let sender = context.sender();
    context.tell(&sender, message);
  }
}

fn main() {
  let mut system = ActorSystem::new("hello", Arc::new(ChannelBoundary::new()));
  attach_wait_driver(&system);

  let echo = system.actor_of_named(Props::new(|| Echo), "echo").expect("start echo");
  let reply = system.actor_selection(&echo.path()).ask("Hello, pekko!").await_result(Duration::from_secs(1));
  println!("{}", reply.downcast_ref::<&str>().expect("the echoed text"));

  system.close().expect("close the system");
}
```

The full file, imports included, uses these:

```rust
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;
```

The system is driven by the calling thread: `ActorSystem::new` builds it, `actor_of_named` starts an actor, and `actor_selection(..).ask(..)` sends a message and waits for the reply. `attach_wait_driver` lets a thread wait inside `await_result`.

## Crate layout

| Crate | Role | `std` |
|:---|:---|:---|
| `fraktor-actor-port` | The traits through which the kernel reaches its environment (execution host, clock, spawner, and so on). | `no_std` |
| `fraktor-actor-kernel-domain` | Pure domain models and decision logic extracted from the kernel (targets for Lean 4 / Aeneas verification). | `no_std` |
| `fraktor-actor-kernel` | The actor kernel itself, written against the port traits. | `no_std` |
| `fraktor-actor-adaptor-std` | The port implementations on the standard library. | `std` |
| `fraktor-actor-adaptor-tokio` | The port implementations on Tokio. | Tokio |
| `fraktor-actor` | The bundle that assembles a system on `std`. It holds the `adaptor` module and provides the `std` and `tokio` features. | Optional |
| `fraktor-actor-typed` | Typed actor layer (`Behavior`, `Behaviors`, `ActorContext`, supervision, timers, stash) built on `fraktor-actor-kernel` and `fraktor-actor-port`. | `no_std` |
| `fraktor-testkit` | Test actors and probes for testing code built on the classic kernel. | `std` |
| `fraktor-testkit-typed` | `BehaviorTestKit`, `ActorTestKit`, `TestProbe`, and `LoggingTestKit` for testing typed actors. | `std` |

**Port & Adaptor.** The kernel never calls the standard library or a runtime directly. It reaches the outside world only through the traits in `fraktor-actor-port`, and `fraktor-actor-adaptor-std` or `fraktor-actor-adaptor-tokio` supplies those traits for a concrete environment. The final binary links exactly one execution host. Because the kernel depends on the port alone, the same kernel code builds for a standard-library host and for an embedded target such as `thumbv7em-none-eabihf`. The execution host also supplies the randomness each actor system draws its uid from (`ExecutionHost::random_u64`), so an environment without `std` needs an adaptor that reads the platform's randomness. That adaptor is still to come: until then, the bundle built without `std` links a stand-in host that panics when a system is created.

The bundle `fraktor-actor` takes the `std` feature by default and also offers `tokio`. The convenience imports a user will rely on are still being defined and will be settled before the first release, so use the paths shown above for now.

## Documentation

- Developer guides (porting, testing/Quint/MBT, Lean 4/Aeneas, GitHub workflow): [docs/guides/README.md](docs/guides/README.md)
- Design decisions: [docs/decisions/](docs/decisions/)
- Differences from Pekko v2.0.0: [docs/pekko-differences/](docs/pekko-differences/README.md)
- The actor-typed porting plan: [docs/design/actor-typed-plan.md](docs/design/actor-typed-plan.md)
- The stream porting plan: [docs/design/stream-port-plan.md](docs/design/stream-port-plan.md)
- The progress ledger: [ledger/README.md](ledger/README.md)
- How this repository is built and checked: [AGENTS.md](AGENTS.md)

## Getting help

- Issues: https://github.com/ideo-plus/fraktor-rs/issues
- Before reporting a difference from Pekko, check [docs/pekko-differences/](docs/pekko-differences/README.md). If it is already listed, the place to restore it is written there.

## Contributing

[AGENTS.md](AGENTS.md) carries the rules every change follows, and the table in it pairs each rule with the local command that checks it. Pekko v2.0.0 semantics come first, and a test comes before the port of each case.

## Acknowledgements

This project would not exist without [Apache Pekko](https://pekko.apache.org/), and the Akka project from which Pekko derives. We are grateful to the Apache Pekko community and its contributors, and to everyone whose design and code this port follows.

We use Pekko under the [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0), and we reproduce the notices the license requires. The complete notices, including those of the projects Pekko itself builds on, are in [NOTICE](NOTICE).

fraktor-rs is an independent project. It is not an Apache Software Foundation project, it is not endorsed by the Apache Pekko community, and the name and logo of Apache Pekko belong to their owners and are not used as the name of this project.

## License

Apache-2.0. See [LICENSE-APACHE](LICENSE-APACHE). Each source file states its license in the `SPDX-License-Identifier` header at the top of the file, and the notices required for files derived from Apache Pekko (and Akka) are in [NOTICE](NOTICE).
