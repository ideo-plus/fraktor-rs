use crate::spec::{Difference, LintSpec};

pub(crate) const SPEC: LintSpec = LintSpec {
  dir: "module-wiring",
  rules: &["module-wiring"],
  adaptations: &[],
  differences: &[Difference {
    case: "allow_comment_ok.rs",
    expected: &[("allow_comment_ok.rs", 6), ("allow_comment_ok.rs", 13), ("allow_comment_ok.rs", 15)],
    reason: "#1044 で抑制の仕組みを消した。旧 lint の許可（`#[allow]` 属性と許可コメント）は写さないので、旧 lint が許可していた箇所も違反になる",
  }],
};
