use crate::domain::{CaseFacts, Status, TriageFacts};

/// One ledger node, reduced to the facts the completion rules read.
#[derive(Clone, Copy, Debug)]
pub struct NodeFacts {
  pub status:           Status,
  pub triage:           Option<TriageFacts>,
  pub cases:            Option<CaseFacts>,
  /// `cases.carried` entries whose `rust_test` is not the main test file.
  pub carried_external: u32,
  /// `cases` is present but not a mapping. `ledger_node_check.check_node`
  /// reports that and stops, before any count or `#[ignore]` check.
  pub cases_malformed:  bool,
  /// Counted Rust tests of the node that carry `#[ignore]`
  /// (`ledger_ignored_cases.ignored_counted_tests`, #1609).
  pub ignored_counted:  u32,
}

impl NodeFacts {
  /// The counted tests under `#[ignore]` the two-stage rule holds against a
  /// green node (`rollup.ignore_problems`, the green check of `ledger_node_check`).
  pub fn ignored_green_tests(self) -> u32 {
    match self.status {
      | Status::Green => self.ignored_counted,
      | _ => 0,
    }
  }
}
