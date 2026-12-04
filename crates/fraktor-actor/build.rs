// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Writes `fraktor-ext.x`, the linker script an embedded binary adds with
//! `-Tfraktor-ext.x`, and puts it on the link search path.
//!
//! The link-time registrations of `library_extension!` live in the linker
//! sections linkme names after the slice. The default `link.x` of
//! `cortex-m-rt` does not know those sections, so it leaves them in RAM
//! outside the `.data` range that start-up copies from flash. The script
//! places them in flash after `.rodata` instead.
//!
//! The section names come from the slice's name, which this script reads
//! from the source file that declares it, so the two cannot drift apart.
//!
//! The script is also what the `links` key in Cargo.toml needs: that key
//! makes Cargo refuse two crates that would both define the execution host
//! symbol (design §2.8, #999).
//!
//! It also turns on the cfg `fraktor_blocking_api` when the `std` feature is
//! on. The kernel builds its blocking waits (`TerminationFuture::await_result`,
//! `ActorSystem::close`, `ActorSystem::attach_wait_driver`) and their error
//! type under that cfg, so a build without `std` does not offer them, as
//! before (#730, #947). It is not a feature a user can turn on: a feature would
//! let a `no_std` build select the waits. CI checks that the waits build
//! without the standard library by setting the cfg through `RUSTFLAGS`.

use std::env;
use std::fs;
use std::path::PathBuf;

/// The source file that declares the slice of link-time registrations.
const SLICE_SOURCE: &str = "src/kernel/extension/library_extension.rs";

/// The declaration whose name the sections take, up to the name.
const SLICE_PREFIX: &str = "pub static ";

/// The type of the slice, after the name.
const SLICE_SUFFIX: &str = ": [LibraryExtension];";

/// The cfg the kernel builds its blocking waits under.
const BLOCKING_API_CFG: &str = "fraktor_blocking_api";

fn main() {
  println!("cargo::rustc-check-cfg=cfg({BLOCKING_API_CFG})");
  if env::var_os("CARGO_FEATURE_STD").is_some() {
    println!("cargo::rustc-cfg={BLOCKING_API_CFG}");
  }
  println!("cargo:rerun-if-changed={SLICE_SOURCE}");
  let source = fs::read_to_string(SLICE_SOURCE).expect("the slice's source file is readable");
  let slice = source
    .lines()
    .find_map(|line| line.trim().strip_prefix(SLICE_PREFIX)?.strip_suffix(SLICE_SUFFIX))
    .expect("the source file declares the slice of link-time registrations");
  let script = format!(
    "SECTIONS\n{{\n  linkme_{slice} : ALIGN(4)\n  {{\n    __start_linkme_{slice} = .;\n    \
     KEEP(*(linkme_{slice}))\n    __stop_linkme_{slice} = .;\n  }} > FLASH\n\n  linkm2_{slice} :\n  {{\n    \
     KEEP(*(linkm2_{slice}))\n  }} > FLASH\n}}\nINSERT AFTER .rodata;\n"
  );
  let out = PathBuf::from(env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
  fs::write(out.join("fraktor-ext.x"), script).expect("the linker script is written");
  println!("cargo:rustc-link-search={}", out.display());
}
