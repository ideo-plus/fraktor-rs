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

#[cfg(any(unix, windows))]
use alloc::vec;
#[cfg(unix)]
use alloc::vec::Vec;
#[cfg(any(unix, windows))]
use core::ptr;
#[cfg(unix)]
use core::{ffi::CStr, mem::MaybeUninit};
#[cfg(windows)]
use std::env;

#[cfg(windows)]
use windows_sys::Win32::{Foundation::ERROR_INSUFFICIENT_BUFFER, System::WindowsProgramming::GetUserNameW};

/// The name the JVM gives a user without a passwd entry.
#[cfg(unix)]
const NO_PASSWD_ENTRY: &str = "?";

/// The name the JVM gives a user Windows does not name.
#[cfg(windows)]
const UNKNOWN_USER: &str = "unknown";

/// The size the passwd buffer starts at, when the platform suggests none.
#[cfg(unix)]
const PASSWD_BUFFER_SIZE: usize = 1024;

/// Returns the name of the user running the process, as the JVM sets its
/// `user.name` system property.
///
/// Pekko reads `user.name` to redact its rendered settings
/// (`ConfigOps.renderWithRedactions` in `pekko.util.Helpers`). The JVM takes
/// it from the OS, not from the environment, so the name is there whatever
/// variables the process has:
///
/// - On Unix, the name of the passwd entry of the real user id, or `?` when the user id has no
///   entry (OpenJDK `src/java.base/unix/native/libjava/java_props_md.c:503-504`). `USER` and
///   `LOGNAME` are not read.
/// - On Windows, `USERNAME` when it is set and not empty, then `GetUserNameW`, or `unknown` when
///   that fails (OpenJDK `src/java.base/windows/native/libjava/java_props_md.c:533-549`).
/// - Elsewhere the OS names no user of the process, and this returns `None`, so the settings are
///   not redacted.
#[must_use]
pub fn user_name() -> Option<String> {
  #[cfg(any(unix, windows))]
  let name = Some(platform_user_name());
  #[cfg(not(any(unix, windows)))]
  let name = None;
  name
}

#[cfg(unix)]
fn platform_user_name() -> String {
  // SAFETY: `getuid` has no preconditions and cannot fail.
  let uid = unsafe { libc::getuid() };
  // SAFETY: `sysconf` has no preconditions; a negative result means no hint.
  let hint = unsafe { libc::sysconf(libc::_SC_GETPW_R_SIZE_MAX) };
  let size = usize::try_from(hint).ok().filter(|&size| size > 0).unwrap_or(PASSWD_BUFFER_SIZE);
  let mut buffer: Vec<libc::c_char> = vec![0; size];
  loop {
    let mut entry = MaybeUninit::<libc::passwd>::uninit();
    let mut found: *mut libc::passwd = ptr::null_mut();
    // SAFETY: `entry` is writable storage for one `passwd`, `buffer` is
    // writable for `buffer.len()` bytes, and `found` is writable; the call
    // writes only through these pointers.
    let status =
      unsafe { libc::getpwuid_r(uid, entry.as_mut_ptr(), buffer.as_mut_ptr(), buffer.len(), &raw mut found) };
    if status == libc::ERANGE {
      let doubled = buffer.len() * 2;
      buffer.resize(doubled, 0);
      continue;
    }
    if status != 0 || found.is_null() {
      return String::from(NO_PASSWD_ENTRY);
    }
    // SAFETY: on success `found` points to `entry`, whose `pw_name` is a
    // NUL-terminated string in `buffer`, which lives until this returns.
    let name = unsafe { CStr::from_ptr((*found).pw_name) };
    return name.to_string_lossy().into_owned();
  }
}

#[cfg(windows)]
fn platform_user_name() -> String {
  if let Some(name) = env::var("USERNAME").ok().filter(|name| !name.is_empty()) {
    return name;
  }
  let mut length: u32 = 0;
  // SAFETY: a null buffer with a zero length asks only for the length,
  // which the call writes through the valid pointer to `length`.
  let sized = unsafe { GetUserNameW(ptr::null_mut(), &raw mut length) };
  // SAFETY: `GetLastError` has no preconditions.
  if sized != 0 || unsafe { windows_sys::Win32::Foundation::GetLastError() } != ERROR_INSUFFICIENT_BUFFER {
    return String::from(UNKNOWN_USER);
  }
  let mut buffer = vec![0u16; length as usize];
  // SAFETY: `buffer` is writable for `length` UTF-16 units, the length the
  // call asked for, and `length` is a valid pointer.
  if unsafe { GetUserNameW(buffer.as_mut_ptr(), &raw mut length) } == 0 {
    return String::from(UNKNOWN_USER);
  }
  // On success `length` counts the terminating NUL.
  let written = (length as usize).saturating_sub(1).min(buffer.len());
  String::from_utf16_lossy(&buffer[..written])
}
