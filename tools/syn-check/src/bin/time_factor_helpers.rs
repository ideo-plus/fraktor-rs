// SPDX-License-Identifier: Apache-2.0

//! CLI entrypoint that prints local non-wall-clock wait call sites as JSON.

use std::{
  collections::BTreeMap,
  env, fs,
  io::{self, Read},
  process::ExitCode,
};

use serde_json::to_string;
use syn_check::time_factor_helpers::non_wall_clock_call_sites;

fn main() -> ExitCode {
  let args: Vec<String> = env::args().skip(1).collect();
  if args.len() == 1 && args[0] == "--stdin" {
    let mut source = String::new();
    if let Err(error) = io::stdin().read_to_string(&mut source) {
      eprintln!("time_factor_helpers: failed to read stdin: {error}");
      return ExitCode::from(1);
    }
    let sites = non_wall_clock_call_sites(&source);
    match to_string(&sites) {
      | Ok(json) => {
        println!("{json}");
        ExitCode::SUCCESS
      },
      | Err(error) => {
        eprintln!("time_factor_helpers: failed to serialize json: {error}");
        ExitCode::from(1)
      },
    }
  } else {
    let mut by_file = BTreeMap::new();
    for path in &args {
      match fs::read_to_string(path) {
        | Ok(source) => {
          by_file.insert(path.clone(), non_wall_clock_call_sites(&source));
        },
        | Err(error) => {
          eprintln!("time_factor_helpers: failed to read {path}: {error}");
          return ExitCode::from(1);
        },
      }
    }
    match to_string(&by_file) {
      | Ok(json) => {
        println!("{json}");
        ExitCode::SUCCESS
      },
      | Err(error) => {
        eprintln!("time_factor_helpers: failed to serialize json: {error}");
        ExitCode::from(1)
      },
    }
  }
}
