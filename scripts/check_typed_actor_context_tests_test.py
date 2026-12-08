#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/check_typed_actor_context_tests.py (#2039)."""

from __future__ import annotations

import io
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

import check_typed_actor_context_tests as checker  # noqa: E402

SAMPLE_ACTOR_CONTEXT = """\
// SPDX-License-Identifier: Apache-2.0
pub trait ActorContext<T: 'static> {
  fn self_ref(&self);
  fn spawn_child(&mut self);
}

impl<T: 'static> dyn ActorContext<T> + '_ {
  pub fn spawn(&mut self) {
    self.spawn_child();
  }
}
"""

SAMPLE_CARGO_TOML = """\
[package]
name = "fraktor-testkit-typed"
version = "0.0.0"

[[test]]
name = "real_system_test"
path = "tests/typed/real_system_test.rs"
"""

SAMPLE_REAL_TEST = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn exercises_context() {
  let kit = ActorTestKit::new("Sample");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.self_ref();
    let _ = ctx.spawn();
    Behaviors::same()
  }));
}
"""


class TypedActorContextTestsGateTest(unittest.TestCase):
    def make_workspace(
        self,
        actor_context: str = SAMPLE_ACTOR_CONTEXT,
        cargo_toml: str = SAMPLE_CARGO_TOML,
        tests: dict[str, str] | None = None,
    ) -> Path:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        actor_context_path = root / checker.ACTOR_CONTEXT_REL
        actor_context_path.parent.mkdir(parents=True, exist_ok=True)
        actor_context_path.write_text(actor_context, encoding="utf-8")

        cargo_path = root / checker.TESTKIT_CARGO_REL
        cargo_path.parent.mkdir(parents=True, exist_ok=True)
        cargo_path.write_text(cargo_toml, encoding="utf-8")

        for rel, body in (tests if tests is not None else {"typed/real_system_test.rs": SAMPLE_REAL_TEST}).items():
            path = root / checker.TESTKIT_TESTS_REL / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body, encoding="utf-8")
        return root

    def run_cli(self, root: Path) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = checker.main(["--root", str(root)])
        return code, stdout.getvalue(), stderr.getvalue()

    def test_real_repository_passes(self) -> None:
        code, stdout, stderr = self.run_cli(REPO)
        self.assertEqual(code, 0, stderr)
        self.assertEqual(stderr, "")
        self.assertIn("0 missing", stdout)

    def test_sample_workspace_passes_with_delegated_erased_method(self) -> None:
        root = self.make_workspace()
        code, stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 0, stderr)
        self.assertIn("2/2 covered, 0 missing", stdout)

    def test_negative_control_adding_untested_trait_method_fails(self) -> None:
        modified = SAMPLE_ACTOR_CONTEXT.replace(
            "  fn spawn_child(&mut self);\n",
            "  fn spawn_child(&mut self);\n  fn untested_mouth(&mut self);\n",
        )
        root = self.make_workspace(actor_context=modified)
        code, stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::untested_mouth", stderr)
        self.assertIn(checker.SUGGESTED_TEST_FILE, stderr)
        self.assertIn("1 missing", stdout)

    def test_negative_control_adding_untested_dyn_method_fails(self) -> None:
        modified = SAMPLE_ACTOR_CONTEXT.replace(
            "  fn spawn_child(&mut self);\n",
            "  fn spawn_child(&mut self);\n  fn pipe_erased(&mut self);\n",
        ).replace(
            "  pub fn spawn(&mut self) {\n    self.spawn_child();\n  }\n",
            "  pub fn spawn(&mut self) {\n    self.spawn_child();\n  }\n"
            "  pub fn pipe_to_self(&mut self) {\n    self.pipe_erased();\n  }\n",
        )
        root = self.make_workspace(actor_context=modified)
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::pipe_to_self", stderr)
        self.assertNotIn("ActorContext::pipe_erased", stderr)

    def test_behavior_test_kit_only_file_does_not_count(self) -> None:
        stub_only = SAMPLE_REAL_TEST.replace("ActorTestKit", "BehaviorTestKit")
        root = self.make_workspace(tests={"typed/real_system_test.rs": stub_only})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_mixed_file_ignores_behavior_test_kit_test_body(self) -> None:
        mixed = """\
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit};

#[test]
fn real_only_calls_self_ref() {
  let kit = ActorTestKit::new("Mixed");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.self_ref();
    Behaviors::same()
  }));
}

#[test]
fn stub_calls_spawn() {
  let mut kit = BehaviorTestKit::new(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.spawn();
    Behaviors::same()
  }));
  kit.run(());
}
"""
        root = self.make_workspace(tests={"typed/real_system_test.rs": mixed})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertNotIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_ignored_test_does_not_count(self) -> None:
        ignored = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn active_only_calls_self_ref() {
  let kit = ActorTestKit::new("Active");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.self_ref();
    Behaviors::same()
  }));
}

#[test]
#[ignore = "not wired yet"]
fn ignored_calls_spawn() {
  let kit = ActorTestKit::new("Ignored");
  let _ = kit.spawn(Behaviors::receive(|ctx, _: ()| {
    let _ = ctx.spawn();
    Behaviors::same()
  }));
}
"""
        root = self.make_workspace(tests={"typed/real_system_test.rs": ignored})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertNotIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_comments_strings_and_testkit_receiver_do_not_count(self) -> None:
        tricky = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn only_kit_spawn_and_commented_self_ref() {
  let kit = ActorTestKit::new("Tricky");
  // ctx.self_ref();
  let _ = "ctx.spawn()";
  let _ = kit.spawn(Behaviors::ignore());
}
"""
        root = self.make_workspace(tests={"typed/real_system_test.rs": tricky})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_unregistered_test_file_does_not_count(self) -> None:
        root = self.make_workspace(
            cargo_toml='[package]\nname = "fraktor-testkit-typed"\nversion = "0.0.0"\n',
            tests={"typed/unregistered_test.rs": SAMPLE_REAL_TEST},
        )
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 1)
        self.assertIn("ActorContext::self_ref", stderr)
        self.assertIn("ActorContext::spawn", stderr)

    def test_helper_function_in_pure_actor_test_kit_file_counts(self) -> None:
        with_helper = """\
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn helper_behavior() {
  let _ = Behaviors::receive(|child_ctx, _: ()| {
    let _ = child_ctx.self_ref();
    let _ = child_ctx.spawn();
    Behaviors::same()
  });
}

#[test]
fn runs_helper() {
  let kit = ActorTestKit::new("Helper");
  helper_behavior();
  let _ = kit;
}
"""
        root = self.make_workspace(tests={"typed/real_system_test.rs": with_helper})
        code, _stdout, stderr = self.run_cli(root)
        self.assertEqual(code, 0, stderr)


if __name__ == "__main__":
    unittest.main()
