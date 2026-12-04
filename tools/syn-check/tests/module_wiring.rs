//! Cases for `module-wiring` that the old UI fixtures do not cover. The old
//! fixtures are single files with inline modules; these split the module
//! tree across files.

use std::{
  fs,
  path::{Path, PathBuf},
};

use syn_check::{layout::Layout, options::Options, report::Report};

const FIXTURES: &str = "tests/ui/synthetic/module-wiring";

fn run(root: &Path, layout: Layout) -> Report {
  let options = Options { layout, rules: Some(vec!["module-wiring".to_string()]) };
  let report = syn_check::run(&[root.to_path_buf()], &options).expect("run the checker");
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  report
}

/// The violations as (path under `base`, line).
fn locations(report: &Report, base: &Path) -> Vec<(String, usize)> {
  report
    .violations
    .iter()
    .filter(|violation| violation.rule == "module-wiring")
    .map(|violation| {
      let path = violation.path.strip_prefix(base).unwrap_or(&violation.path);
      (path.to_string_lossy().replace('\\', "/"), violation.position.line)
    })
    .collect()
}

fn violations(fixture: &str) -> Vec<(String, usize)> {
  let base = Path::new(FIXTURES);
  locations(&run(&base.join(fixture), Layout::Ng), base)
}

fn expected(locations: &[(&str, usize)]) -> Vec<(String, usize)> {
  locations.iter().map(|(path, line)| (path.to_string(), *line)).collect()
}

#[test]
fn leafness_of_file_modules_comes_from_their_files() {
  assert_eq!(
    violations("file_tree"),
    expected(&[
      // `branch.rs` は非 mod-rs なので、`pub mod exposed;` は `branch/exposed.rs` を指す。
      ("file_tree/src/branch.rs", 2),
      ("file_tree/src/lib.rs", 4),
      ("file_tree/src/lib.rs", 6),
    ])
  );
}

#[test]
fn modules_declared_through_inline_modules_resolve_their_children() {
  assert_eq!(
    violations("inline_chain"),
    expected(&[("inline_chain/src/lib.rs", 6), ("inline_chain/src/outer/middle.rs", 1),])
  );
}

#[test]
fn undeclared_files_are_crate_roots() {
  assert_eq!(
    violations("crate_roots"),
    expected(&[
      // クレートのルートは prelude という名前のモジュールではない。
      ("crate_roots/src/bin/prelude.rs", 5),
      // クレートのルートの子は同じディレクトリに置かれる。
      ("crate_roots/tests/it.rs", 1),
    ])
  );
}

#[test]
fn test_only_child_modules_do_not_make_a_branch() {
  assert_eq!(violations("test_hook"), expected(&[("test_hook/src/lib.rs", 4)]));
}

#[test]
fn every_leaf_of_a_use_tree_is_checked() {
  assert_eq!(
    violations("use_forms.rs"),
    expected(&[
      ("use_forms.rs", 13),
      ("use_forms.rs", 15),
      ("use_forms.rs", 16),
      ("use_forms.rs", 17),
      ("use_forms.rs", 18),
      ("use_forms.rs", 22),
    ])
  );
}

#[test]
fn modules_in_function_bodies_belong_to_the_enclosing_module() {
  assert_eq!(violations("body_items.rs"), expected(&[("body_items.rs", 9), ("body_items.rs", 12)]));
}

#[test]
fn include_is_found_by_the_old_text_scan() {
  assert_eq!(
    violations("include.rs"),
    expected(&[
      // 外側と内側のモジュールが同じ位置を見つけるが、1 件にまとめる。
      ("include.rs", 3),
      // 旧 lint と同じく、文字列リテラルの中も拾う。
      ("include.rs", 13),
    ])
  );
}

#[test]
fn path_attributes_are_reported() {
  assert_eq!(violations("path_attrs.rs"), expected(&[("path_attrs.rs", 2), ("path_attrs.rs", 4)]));
}

#[test]
fn sibling_test_hook_needs_cfg_test_on_the_line_before() {
  assert_eq!(violations("hook_with_comment.rs"), expected(&[("hook_with_comment.rs", 3)]));
  assert_eq!(violations("hook_any_cfg.rs"), expected(&[("hook_any_cfg.rs", 2)]));
}

#[test]
fn a_module_without_a_file_is_not_judged() {
  assert_eq!(violations("missing_file.rs"), expected(&[]));
}

#[test]
fn allow_suppresses_nothing_inside_the_next_module() {
  let report = run(&Path::new(FIXTURES).join("suppression/allow_inline_module.rs"), Layout::Ng);
  assert_eq!(
    locations(&report, Path::new(FIXTURES)),
    expected(&[("suppression/allow_inline_module.rs", 3), ("suppression/allow_inline_module.rs", 6)])
  );
}

#[test]
fn allow_file_suppresses_nothing() {
  let report = run(&Path::new(FIXTURES).join("suppression/allow_file.rs"), Layout::Ng);
  assert_eq!(
    locations(&report, Path::new(FIXTURES)),
    expected(&[("suppression/allow_file.rs", 2), ("suppression/allow_file.rs", 4)])
  );
}

#[test]
fn the_layout_does_not_change_the_result() {
  let base = Path::new(FIXTURES);
  for fixture in ["file_tree", "crate_roots", "use_forms.rs"] {
    assert_eq!(
      locations(&run(&base.join(fixture), Layout::Legacy), base),
      locations(&run(&base.join(fixture), Layout::Ng), base),
      "{fixture}"
    );
  }
}

/// A tree with `mod.rs` files. The repository forbids `mod.rs`, so the tree
/// is written to a temporary directory instead of being committed.
#[test]
fn mod_rs_files_resolve_their_children_in_their_own_directory() {
  let root = std::env::temp_dir().join(format!("syn-check-module-wiring-mod-rs-{}", std::process::id()));
  let files = [
    ("src/lib.rs", "mod legacy;\npub mod dup;\n\npub use legacy::Legacy;\n"),
    ("src/legacy/mod.rs", "mod part;\npub mod open;\n\npub use part::Legacy;\n"),
    ("src/legacy/part.rs", "pub struct Legacy;\n"),
    ("src/legacy/open.rs", "pub struct Open;\n"),
    // `dup.rs` と `dup/mod.rs` が両方あるので、rustc はどちらも選ばない。
    ("src/dup.rs", "pub struct Dup;\n"),
    ("src/dup/mod.rs", "pub struct Dup;\n"),
  ];
  if root.exists() {
    fs::remove_dir_all(&root).expect("remove fixtures left by an earlier run");
  }
  for (path, text) in files {
    let path: PathBuf = root.join(path);
    fs::create_dir_all(path.parent().expect("has a directory")).expect("create a directory");
    fs::write(path, text).expect("write a fixture");
  }
  let report = run(&root, Layout::Ng);
  fs::remove_dir_all(&root).expect("remove the fixtures");
  assert_eq!(locations(&report, &root), expected(&[("src/legacy/mod.rs", 2), ("src/lib.rs", 4)]));
}

fn one_violation(fixture: &str, file: &str, line: usize) -> Vec<(String, usize)> {
  vec![(format!("port_reexport/{fixture}/crates/fraktor-actor/{file}"), line)]
}

/// The one violation of `fixture`, in its kernel crate.
fn one_kernel_violation(fixture: &str, file: &str, line: usize) -> Vec<(String, usize)> {
  vec![(format!("port_reexport/{fixture}/crates/fraktor-actor-kernel/{file}"), line)]
}

#[test]
fn the_listed_reexports_from_the_workspace_port_crate_pass() {
  assert_eq!(violations("port_reexport/allowed"), expected(&[]));
}

#[test]
fn reexports_outside_the_port_list_still_fail() {
  assert_eq!(
    violations("port_reexport/rejected"),
    expected(&[
      // 一覧の葉でも、別の crate からの再公開は落ちる。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel/io/dns.rs", 1),
      // scheduler.rs でも、TickOutcome でない葉は落ちる。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel/scheduler.rs", 1),
      // scheduler.rs の TickOutcome でも、別の crate からなら落ちる。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel/scheduler.rs", 2),
      // scheduler.rs の TickOutcome でも、名前を付け替えれば落ちる。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel/scheduler.rs", 3),
      // port の crate でも、一覧に無い葉は落ちる。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel/sync.rs", 1),
      // 一覧の葉でも、一覧に無いファイルからは落ちる。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel/sync.rs", 2),
      // port の crate の中のモジュールを通る道は、一覧の形ではない。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel/sync.rs", 3),
      // DNS の契約も、別のファイルからは再公開できない。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel/sync.rs", 4),
      // TickOutcome も、scheduler.rs のほかからは再公開できない。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel/sync.rs", 5),
      // 外部の crate は今までどおり落ちる。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel.rs", 1),
      // 名前の似た crate は一覧に無い。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel.rs", 2),
      // 一覧の葉でも、名前を付け替えれば落ちる。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/kernel.rs", 3),
      // 外部の crate の丸ごとの再公開も落ちる。
      ("port_reexport/rejected/crates/fraktor-actor-kernel/src/lib.rs", 1),
    ])
  );
}

#[test]
fn a_crate_named_like_the_port_but_not_the_workspace_one_fails() {
  // 別の package を fraktor-actor-port という名前で依存に入れたもの。
  assert_eq!(violations("port_reexport/renamed"), one_kernel_violation("renamed", "src/kernel.rs", 1));
  // registry の fraktor-actor-port。
  assert_eq!(violations("port_reexport/registry"), one_kernel_violation("registry", "src/kernel.rs", 1));
  // 隣のディレクトリにある package の名前が fraktor-actor-port ではないもの。
  assert_eq!(violations("port_reexport/impostor"), one_kernel_violation("impostor", "src/kernel.rs", 1));
}

#[test]
fn a_listed_leaf_inside_an_inline_module_or_a_function_body_fails() {
  assert_eq!(
    violations("port_reexport/nested"),
    expected(&[
      ("port_reexport/nested/crates/fraktor-actor-kernel/src/kernel.rs", 2),
      ("port_reexport/nested/crates/fraktor-actor-kernel/src/kernel.rs", 6),
    ])
  );
}

#[test]
fn the_dependency_text_outside_a_dependency_declaration_does_not_count() {
  // コメントと、[package] の別のキーにだけ同じ文字列があるもの。
  assert_eq!(violations("port_reexport/not_declared"), one_kernel_violation("not_declared", "src/kernel.rs", 1));
  // [package.metadata] の複数行の文字列の中にだけあるもの。読めない形として、安全側に落とす。
  assert_eq!(
    violations("port_reexport/multiline_string"),
    one_kernel_violation("multiline_string", "src/kernel.rs", 1)
  );
}

#[test]
fn a_port_crate_outside_the_workspace_fails() {
  assert_eq!(
    violations("port_reexport/outside_workspace"),
    one_kernel_violation("outside_workspace", "src/kernel.rs", 1)
  );
}

#[test]
fn a_use_that_mixes_a_listed_and_an_unlisted_leaf_fails_on_the_unlisted_one_only() {
  // 各行で一覧に無い方だけが落ちる。
  assert_eq!(
    violations("port_reexport/mixed"),
    expected(&[
      ("port_reexport/mixed/crates/fraktor-actor-kernel/src/kernel/io/dns.rs", 1),
      ("port_reexport/mixed/crates/fraktor-actor-kernel/src/kernel/sync.rs", 1),
    ])
  );
}

#[test]
fn reexports_from_the_adaptor_outside_its_list_fail() {
  assert_eq!(
    violations("port_reexport/adaptor_rejected"),
    expected(&[
      // 出所：別の crate からの同じ名前。
      ("port_reexport/adaptor_rejected/crates/fraktor-actor/src/adaptor.rs", 1),
      // 出所：adaptor の名前でも、port からは再公開できない。
      ("port_reexport/adaptor_rejected/crates/fraktor-actor/src/adaptor.rs", 2),
      // 名前：一覧に無い葉。
      ("port_reexport/adaptor_rejected/crates/fraktor-actor/src/adaptor.rs", 3),
      // 別名：名前の付け替え。
      ("port_reexport/adaptor_rejected/crates/fraktor-actor/src/adaptor.rs", 4),
      // 階層：adaptor-std の中のモジュールを通る道。
      ("port_reexport/adaptor_rejected/crates/fraktor-actor/src/adaptor.rs", 5),
      // ワイルドカード。
      ("port_reexport/adaptor_rejected/crates/fraktor-actor/src/adaptor.rs", 6),
      // 7 行目の SystemClock は一覧どおりなので通る（この構成の manifest は正しい）。
      // ファイル：一覧の名前でも、adaptor.rs のほかからは再公開できない。
      ("port_reexport/adaptor_rejected/crates/fraktor-actor/src/kernel.rs", 1),
    ])
  );
}

#[test]
fn reexports_of_the_grouped_names_fail_outside_their_listed_group() {
  // S6c（#1010）で出所がまとまりに移った17件の拒否の対照。
  let line = |file: &str, line: usize| {
    let krate = if file.starts_with("src/kernel") { "fraktor-actor-kernel" } else { "fraktor-actor" };
    (format!("port_reexport/group_rejected/crates/{krate}/{file}"), line)
  };
  let mut expected_lines = Vec::new();
  // sync.rs の 1・2 行目：2つの区切りの旧い出所。
  // 3 行目：別のまとまり。4 行目：まとまりの中の葉を通る道。5 行目：4つの区切り。
  // 6 行目：ワイルドカード。7 行目：別名。8 行目：一覧のまとまりと名前でも、一覧に無いファイル。
  expected_lines.extend((1..=8).map(|n| line("src/kernel/sync.rs", n)));
  // supervision.rs、scheduler.rs：2つの区切りの旧い出所。
  expected_lines.extend((1..=2).map(|n| line("src/kernel/supervision.rs", n)));
  expected_lines.push(line("src/kernel/scheduler.rs", 1));
  // io/dns.rs の 1〜8 行目：2つの区切りの旧い出所。9 行目：id の名前を dns のまとまりから。
  expected_lines.extend((1..=9).map(|n| line("src/kernel/io/dns.rs", n)));
  // kernel.rs：根に残る名前に、まとまりを付けた道。
  expected_lines.push(line("src/kernel.rs", 1));
  // adaptor.rs の 1〜4 行目：2つの区切りの旧い出所。5 行目：別のまとまり。
  // 6 行目：まとまりの中の葉を通る道。7 行目：ワイルドカード。8 行目：根に残る名前に、まとまりを付けた道。
  // 9 行目：adaptor-std の名前を、port の同じ名前のまとまりから。
  expected_lines.extend((1..=9).map(|n| line("src/adaptor.rs", n)));
  let mut actual = violations("port_reexport/group_rejected");
  actual.sort();
  expected_lines.sort();
  assert_eq!(actual, expected_lines);
}

#[test]
fn the_reexport_from_the_bundles_own_kernel_fails_after_the_split() {
  // S7（#947）の src/adaptor.rs の crate::kernel::actor_system::TerminationWaitError の1件は、
  // S10-3（#950）で kernel が別の crate に移ったので、許しを外した。今は fraktor_actor_kernel から。
  assert_eq!(violations("port_reexport/kernel_allowed"), one_violation("kernel_allowed", "src/adaptor.rs", 1));
}

#[test]
fn reexports_from_the_kernel_outside_the_listed_one_fail() {
  let line = |file: &str, line: usize| (format!("port_reexport/kernel_rejected/crates/fraktor-actor/{file}"), line);
  // adaptor.rs の 1 行目：出所の違い。2 行目：名前の違い。3 行目：別名。4 行目：ワイルドカード。
  // 5 行目：self から。6 行目：super から。7 行目：葉を通る道。9 行目：インラインのモジュールの中。
  let mut expected_lines: Vec<_> = [1, 2, 3, 4, 5, 6, 7, 9].into_iter().map(|n| line("src/adaptor.rs", n)).collect();
  // kernel.rs：一覧の道でも、一覧に無いファイル。
  expected_lines.push(line("src/kernel.rs", 1));
  let mut actual = violations("port_reexport/kernel_rejected");
  actual.sort();
  expected_lines.sort();
  assert_eq!(actual, expected_lines);
}

#[test]
fn the_adaptor_dependency_must_be_optional_and_enabled_by_std() {
  // optional でない adaptor-std への依存。
  assert_eq!(
    violations("port_reexport/adaptor_not_optional"),
    one_violation("adaptor_not_optional", "src/adaptor.rs", 1)
  );
  // optional だが、std の feature が有効にしていない。
  assert_eq!(
    violations("port_reexport/adaptor_not_enabled"),
    one_violation("adaptor_not_enabled", "src/adaptor.rs", 1)
  );
}

/// The violations of `fixture`, sorted.
fn sorted_violations(fixture: &str) -> Vec<(String, usize)> {
  let mut actual = violations(&format!("port_reexport/{fixture}"));
  actual.sort();
  actual
}

/// The lines of `file` in the crate directory `krate` of `fixture`, sorted.
fn lines_in(fixture: &str, krate: &str, file: &str, lines: &[usize]) -> Vec<(String, usize)> {
  let mut expected: Vec<_> =
    lines.iter().map(|line| (format!("port_reexport/{fixture}/crates/{krate}/{file}"), *line)).collect();
  expected.sort();
  expected
}

#[test]
fn the_layout_before_the_kernel_split_fails() {
  // S10-3（#950）で移る間の許しを外した：バンドルが port の17件と、自分の kernel の1件を再公開する
  // 分ける前の形は、どれも落ちる。adaptor-std の10件は今も通る。
  let fixture = "today_allowed";
  let krate = "fraktor-actor";
  let mut expected_lines = lines_in(fixture, krate, "src/adaptor.rs", &[11]);
  expected_lines.extend(lines_in(fixture, krate, "src/kernel.rs", &[1]));
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/actor.rs", &[1, 2]));
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/dispatch.rs", &[1]));
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/io/dns.rs", &[1, 2, 3, 4, 5, 6, 7, 8]));
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/scheduler.rs", &[3, 5]));
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/supervision.rs", &[1, 2]));
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/sync.rs", &[1, 2]));
  expected_lines.sort();
  assert_eq!(sorted_violations(fixture), expected_lines);
}

#[test]
fn the_layout_after_the_kernel_split_passes() {
  // S10-3（#950）：kernel の crate が port の17件を、バンドルが adaptor-std の10件と、
  // fraktor_actor_kernel の根の kernel、TerminationWaitError、ask の9件を再公開する。
  assert_eq!(sorted_violations("split_allowed"), expected(&[]));
  // 依存の形の対照の基になる構成。
  assert_eq!(sorted_violations("kernel_dependency_allowed"), expected(&[]));
}

#[test]
fn a_crate_that_is_neither_the_bundle_nor_the_kernel_crate_cannot_reexport_the_port() {
  // fraktor-testkit の manifest は kernel の crate と同じ形でも、17件はどれも落ちる。
  // 同じ workspace の kernel の crate の Clock は通る。
  let fixture = "third_crate";
  let krate = "fraktor-testkit";
  let mut expected_lines = lines_in(fixture, krate, "src/kernel.rs", &[1]);
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/actor.rs", &[1, 2]));
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/dispatch.rs", &[1]));
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/io/dns.rs", &[1, 2, 3, 4, 5, 6, 7, 8]));
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/scheduler.rs", &[3, 5]));
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/supervision.rs", &[1, 2]));
  expected_lines.extend(lines_in(fixture, krate, "src/kernel/sync.rs", &[1, 2]));
  expected_lines.sort();
  assert_eq!(sorted_violations(fixture), expected_lines);
}

#[test]
fn the_kernel_crate_cannot_reexport_what_only_the_bundle_may() {
  // kernel の crate の manifest は、バンドルの条件（adaptor-std の optional な依存と std の feature、
  // fraktor-actor-kernel の依存と blocking-api）を満たす形にしてある。落ちる理由は、再公開する crate だけである。
  let fixture = "kernel_crate_rejected";
  let krate = "fraktor-actor-kernel";
  // adaptor.rs の 1・2 行目：adaptor-std の名前。3・4 行目：fraktor_actor_kernel の名前。
  // 5 行目：crate::kernel からの TerminationWaitError。
  let mut expected_lines = lines_in(fixture, krate, "src/adaptor.rs", &[1, 2, 3, 4, 5]);
  // lib.rs：根の kernel。
  expected_lines.extend(lines_in(fixture, krate, "src/lib.rs", &[1]));
  expected_lines.sort();
  // kernel.rs の port の Clock は通る。
  assert_eq!(sorted_violations(fixture), expected_lines);
}

#[test]
fn reexports_from_the_kernel_crate_outside_the_approved_ones_fail() {
  let fixture = "bundle_kernel_rejected";
  let krate = "fraktor-actor";
  // lib.rs の 1 行目：kernel のほかのモジュールを根で。2 行目：別名。3 行目：ワイルドカード。
  // 4 行目：kernel のほかのモジュール。5 行目は承認の1件なので通る。7 行目：インラインのモジュールの中。
  // 11 行目：関数本体の中。13 行目は承認の library_extension で通る。14 行目：その別名。
  // 15 行目：別の macro。16 行目：同じ名前でも kernel のモジュールを通る道（定義元でない）。
  let mut expected_lines = lines_in(fixture, krate, "src/lib.rs", &[1, 2, 3, 4, 7, 11, 14, 15, 16]);
  // adaptor.rs の 1 行目：pattern の、9件のほかの名前。2 行目：ResolveOneFuture を pattern から。
  // 3 行目：AskFuture を actor から。4 行目：TerminationWaitError を actor から。
  // 5 行目：一覧に無い kernel の型。6 行目：別名。7 行目：ワイルドカード。8 行目：葉のモジュールを通る道。
  // 9 行目：モジュールを欠いた道。10 行目：根の kernel を一覧に無いファイルで。
  // 11 行目：{AskError, AskHandle} の AskHandle だけ。12 行目は承認の1件なので通る。
  // 14 行目：インラインのモジュールの中。18 行目：関数本体の中。
  // 20 行目：承認の library_extension を一覧に無いファイルで。
  expected_lines.extend(lines_in(fixture, krate, "src/adaptor.rs", &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 14, 18, 20]));
  // kernel.rs：承認の名前でも、一覧に無いファイル。
  expected_lines.extend(lines_in(fixture, krate, "src/kernel.rs", &[1, 2]));
  expected_lines.sort();
  assert_eq!(sorted_violations(fixture), expected_lines);
}

#[test]
fn the_bundle_must_depend_on_the_kernel_crate_by_the_one_listed_path_dependency() {
  // 各 fixture は kernel_dependency_allowed の manifest を1か所だけ変えたもの。
  // lib.rs の根の kernel と adaptor.rs の TerminationWaitError が落ち、adaptor.rs の 2 行目の
  // adaptor-std の SystemClock は通る（manifest は読めている）。
  for fixture in [
    // registry の版。
    "kernel_registry",
    // 別の package を fraktor-actor-kernel という名前で入れたもの。
    "kernel_renamed",
    // optional = true。
    "kernel_optional",
    // std が fraktor-actor-kernel/blocking-api を有効にしない（別の feature が有効にする）。
    "kernel_blocking_api_not_enabled",
    // [dev-dependencies] にだけある。
    "kernel_dev_only",
    // [dependencies] と [dev-dependencies] に重ねて宣言する。
    "kernel_declared_twice",
    // 一覧に無いキー（default-features）を足す。
    "kernel_extra_key",
    // 文字列の中の空白だけが違うパス（#1090 のレビュー）。
    "kernel_spaced_path",
  ] {
    let mut expected_lines = lines_in(fixture, "fraktor-actor", "src/lib.rs", &[1]);
    expected_lines.extend(lines_in(fixture, "fraktor-actor", "src/adaptor.rs", &[1]));
    expected_lines.sort();
    assert_eq!(sorted_violations(fixture), expected_lines, "{fixture}");
  }
}

#[test]
fn the_kernel_crate_must_declare_the_port_once() {
  // kernel の crate が port を [dependencies] と [dev-dependencies] に重ねて宣言する。
  assert_eq!(
    sorted_violations("kernel_port_declared_twice"),
    lines_in("kernel_port_declared_twice", "fraktor-actor-kernel", "src/kernel.rs", &[1])
  );
}
