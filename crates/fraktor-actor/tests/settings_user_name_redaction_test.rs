// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// The user name a std boundary hides in the settings text (#1619).
//
// Pekko v2.0.0 replaces `System.getProperty("user.name")` with `<username>`
// when it renders the settings (actor/src/main/scala/org/apache/pekko/util/
// Helpers.scala:190-194, used by `Settings.toString` at
// actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:491). On Unix
// the JVM takes `user.name` from the passwd entry of the real user id and
// does not read `USER` or `LOGNAME` (OpenJDK
// src/java.base/unix/native/libjava/java_props_md.c:503-504). Each case runs
// this test binary again as a child with the environment it names, and the
// child checks the settings text against the name `id -un` reports.

#![cfg(unix)]

use std::env;
use std::process::Command;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};

/// Set in the child, which then checks the settings text instead of
/// starting another child.
const CHILD_MARKER: &str = "FRAKTOR_SETTINGS_USER_NAME_CHILD";

/// The marker the settings put in place of the user's name.
const REDACTED: &str = "<username>";

/// A name for the bogus environment that cannot hold `user_name`: it repeats
/// `b` when `user_name` is only `a`s, and `a` otherwise, so it lacks a letter
/// of `user_name` or is longer than it.
fn bogus_user_name(user_name: &str) -> String {
  let letter = if user_name.chars().all(|letter| letter == 'a') { 'b' } else { 'a' };
  letter.to_string().repeat(user_name.chars().count() + 1)
}

/// The home path of `name` in the settings, and the form a settings text
/// that hides `user_name` gives it. Only the path is compared, since the
/// user's name may also occur in the fixed parts of the text.
fn home_path(name: &str, user_name: &str) -> (String, String) {
  let path = format!("/home/{name}/");
  let redacted = path.replace(user_name, REDACTED);
  (path, redacted)
}

/// A setup that holds home directories, as
/// `pekko.test.java.property.home = "${user.home}"` does in
/// ActorSystemSpec.scala:412-428. A system keeps one setup of each type, so
/// one setup holds every path.
#[derive(Debug)]
struct UserHomes {
  #[expect(dead_code, reason = "read only through Debug, which renders the settings")]
  paths: Vec<String>,
}

impl Setup for UserHomes {}

/// The name of the user running the process, as the OS reports it.
fn os_user_name() -> String {
  let output = Command::new("id").arg("-un").output().expect("id runs");
  assert!(output.status.success(), "id -un fails: {output:?}");
  String::from_utf8(output.stdout).expect("the user name is UTF-8").trim().to_owned()
}

/// Runs `test` again in a child with `configure` applied to its environment,
/// and checks that the child ran that one test and it passed.
fn run_in_child(test: &str, configure: impl FnOnce(&mut Command)) {
  let mut command = Command::new(env::current_exe().expect("the test binary has a path"));
  command.args(["--exact", test, "--test-threads=1"]).env(CHILD_MARKER, "1");
  configure(&mut command);
  let output = command.output().expect("the child runs");
  let stdout = String::from_utf8_lossy(&output.stdout);
  assert!(
    output.status.success() && stdout.contains("test result: ok. 1 passed"),
    "the child fails: {stdout}{}",
    String::from_utf8_lossy(&output.stderr)
  );
}

/// The settings text of a system on the std boundary, whose setup holds
/// `/home/<name>/` for each of `names`.
fn settings_text(names: &[&str]) -> String {
  let paths = names.iter().map(|name| home_path(name, name).0).collect();
  let setup = ActorSystemSetup::empty().with_setup(UserHomes { paths });
  let mut system = ActorSystem::with_setup("settings-user-name", Arc::new(ChannelBoundary::new()), setup);
  let text = system.settings().to_string();
  system.close().expect("the system ends");
  text
}

#[test]
fn hides_the_os_user_name_without_user_variables() {
  if env::var_os(CHILD_MARKER).is_none() {
    run_in_child("hides_the_os_user_name_without_user_variables", |command| {
      command.env_remove("USER").env_remove("LOGNAME");
    });
    return;
  }
  assert!(env::var_os("USER").is_none() && env::var_os("LOGNAME").is_none());
  let user_name = os_user_name();

  let text = settings_text(&[&user_name]);

  let (path, redacted) = home_path(&user_name, &user_name);
  assert!(!text.contains(&path), "the settings name the user {user_name}: {text}");
  assert!(text.contains(&redacted), "the settings do not mark the user name: {text}");
}

#[test]
fn hides_the_os_user_name_and_not_the_one_the_environment_names() {
  if env::var_os(CHILD_MARKER).is_none() {
    run_in_child("hides_the_os_user_name_and_not_the_one_the_environment_names", |command| {
      let bogus = bogus_user_name(&os_user_name());
      command.env("USER", &bogus).env("LOGNAME", &bogus);
    });
    return;
  }
  let user_name = os_user_name();
  let bogus = env::var("USER").expect("the child has the bogus USER");
  assert_eq!(bogus, bogus_user_name(&user_name));

  let text = settings_text(&[&user_name, &bogus]);

  let (path, redacted) = home_path(&user_name, &user_name);
  assert!(!text.contains(&path), "the settings name the user {user_name}: {text}");
  assert!(text.contains(&redacted), "the settings do not mark the user name: {text}");
  let (_, bogus_path) = home_path(&bogus, &user_name);
  assert!(text.contains(&bogus_path), "the settings hide {bogus}, a name the OS does not give the user: {text}");
}
