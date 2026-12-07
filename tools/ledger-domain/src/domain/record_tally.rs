/// What the rules need to know about one list of case records
/// (`cases.excluded` or `cases.not_built`).
#[derive(Clone, Copy, Debug)]
pub struct RecordTally {
  pub len:             u32,
  /// Records `rollup.py` rejects. For `not_built` that is not
  /// `is_valid_not_built_case`; for `excluded` not a mapping with a human approval.
  pub rollup_invalid:  u32,
  /// Records `ledger_case_fields._approved_names` rejects. It strips the name
  /// and also asks an excluded record for a reason.
  pub strict_invalid:  u32,
  /// Two mappings with non-blank names share the stripped name.
  pub duplicate_names: bool,
}

impl RecordTally {
  /// `_approved_count` is not `None`.
  pub fn strictly_approved(self) -> bool {
    self.strict_invalid == 0 && !self.duplicate_names
  }
}
