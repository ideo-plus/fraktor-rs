#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise the test time factor gate with Rust source fixtures."""

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

CHECKER = Path(__file__).with_name("check_test_time_factor.py")


class TestTimeFactorGateTest(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.baseline = self.root / "scripts/test-time-factor-baseline.json"
        self.baseline.parent.mkdir()
        self.baseline.write_text("{}\n", encoding="utf-8")

    def write(self, path: str, source: str) -> None:
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(source, encoding="utf-8")

    def check(self) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        env.pop("GITHUB_EVENT_NAME", None)
        env.pop("MBT_BASE_SHA", None)
        return subprocess.run(
            [sys.executable, str(CHECKER), "--root", str(self.root)],
            env=env, capture_output=True, text=True, check=False,
        )

    def git(self, *args: str) -> None:
        subprocess.run(
            ["git", "-C", str(self.root), "-c", "user.name=Test", "-c", "user.email=test@example.invalid", *args],
            check=True, capture_output=True,
        )

    def test_raw_wall_clock_waits_fail_in_integration_and_unit_tests(self) -> None:
        self.write("crates/actor/tests/nested/waits.rs", "fn waits() {\n  thread::sleep(Duration::from_millis(50));\n}\n")
        self.write("crates/actor/src/probe_test.rs", "fn probe() {\n  probe.expect_no_message(Duration::from_millis(50));\n}\n")
        result = self.check()
        self.assertEqual(result.returncode, 1, f"checker accepted raw waits: {result.stdout} {result.stderr}")
        self.assertIn("crates/actor/tests/nested/waits.rs:2:", result.stderr)
        self.assertIn("sleep", result.stderr)
        self.assertIn("crates/actor/src/probe_test.rs:2:", result.stderr)
        self.assertIn("expect_no_message", result.stderr)
        self.assertIn("TestKitSettings::dilated", result.stderr)

    def test_scaled_waits_zero_virtual_time_and_non_wait_values_pass(self) -> None:
        self.write("crates/actor/tests/waits.rs", """
fn waits() {
  thread::sleep(settings.dilated(Duration::from_millis(50)));
  probe.expect_no_message(dilated(settings, Duration::from_millis(50)));
  probe.expect_no_message_within(Duration::ZERO);
  tokio::time::advance(Duration::from_millis(50)).await;
  clock.advance(Duration::from_secs(3));
  timeout(Duration::from_millis(50), |delay| clock.after(delay), pending::<u32>);
  probe.expect_msg_within(Duration::from_secs(1), &expected);
  spec.within(Duration::from_secs(1), |_| (),);
  assert_eq!(configured_value, Timeout::new(Duration::from_secs(1)));
  // thread::sleep(Duration::from_millis(1));
  let example = r#"thread::sleep(Duration::from_millis(1));"#;
}
""")
        self.write("crates/actor/src/production.rs", "fn delay() { thread::sleep(Duration::from_millis(50)); }\n")
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_one_scaled_argument_cannot_hide_an_unscaled_interval(self) -> None:
        self.write("crates/actor/tests/waits.rs", """
fn waits() {
  thread::sleep(
    settings.dilated(Duration::from_secs(1)));  // scaled
  probe.await_assert(settings.dilated(Duration::from_secs(1)), /* interval */
    Duration::from_millis(10), || ());
  let outcome = reply.try_await_result(Duration::from_secs(1));
  let deadline = Instant::now() + Duration::from_secs(1);
  let timed = tokio::time::timeout(Duration::from_millis(25), ready::<Result<u8, ()>>(Ok(1))).await;
}
""")
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr.count("unscaled"), 4, result.stderr)
        self.assertIn("await_assert(Duration::from_millis(10))", result.stderr)
        self.assertIn("try_await_result(Duration::from_secs(1))", result.stderr)
        self.assertIn("deadline(Duration::from_secs(1))", result.stderr)
        self.assertIn("timeout(Duration::from_millis(25))", result.stderr)

    def test_only_an_environment_factor_can_scale_a_duration_via_multiplication(self) -> None:
        self.write("crates/actor/tests/waits.rs", """
fn scaled() {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").unwrap().parse().unwrap();
  thread::sleep(Duration::from_millis(50).mul_f64(factor));
}
fn raw() {
  let factor = 1.0;
  thread::sleep(Duration::from_millis(50).mul_f64(factor));
}
""")
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stderr.count("unscaled"), 1, result.stderr)
        self.assertIn("raw: sleep(Duration::from_millis(50))", result.stderr)

    def test_baseline_does_not_hide_new_waits_in_an_existing_file(self) -> None:
        path = "crates/actor/tests/waits.rs"
        self.baseline.write_text(json.dumps({path: {"waits: sleep(Duration::from_millis(50))": 1}}), encoding="utf-8")
        self.write(path, "fn waits() { thread::sleep(Duration::from_millis(50)); }\n")
        self.assertEqual(self.check().returncode, 0)
        self.write(path, "fn waits() { thread::sleep(Duration::from_millis(60)); }\n")
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertIn("Duration::from_millis(60)", result.stderr)
        self.assertIn("shrink", result.stderr)

    def test_a_new_baseline_entry_fails_even_when_the_wait_matches(self) -> None:
        self.git("init", "-q", "-b", "main")
        self.git("add", ".")
        self.git("commit", "-qm", "empty baseline")
        path = "crates/actor/tests/waits.rs"
        self.write(path, "fn waits() { thread::sleep(Duration::from_millis(50)); }\n")
        self.baseline.write_text(json.dumps({path: {"waits: sleep(Duration::from_millis(50))": 1}}), encoding="utf-8")
        result = self.check()
        self.assertEqual(result.returncode, 1)
        self.assertIn(f"added allowance for {path}", result.stderr)

    def test_migration_prompts_baseline_shrink_and_reintroduction_fails(self) -> None:
        path = "crates/actor/tests/waits.rs"
        raw = "fn waits() { thread::sleep(Duration::from_millis(50)); }\n"
        scaled = "fn waits() { thread::sleep(settings.dilated(Duration::from_millis(50))); }\n"
        self.baseline.write_text(json.dumps({path: {"waits: sleep(Duration::from_millis(50))": 1}}), encoding="utf-8")
        self.write(path, raw)
        self.git("init", "-q", "-b", "main")
        self.git("add", ".")
        self.git("commit", "-qm", "existing wait accounted for")

        self.write(path, scaled)
        migrated = self.check()
        self.assertEqual(migrated.returncode, 0, migrated.stderr)
        self.assertIn("shrink", migrated.stderr)
        self.git("commit", "-qam", "scale the existing wait")

        self.write(path, raw)
        reintroduced = self.check()
        self.assertEqual(reintroduced.returncode, 1, reintroduced.stderr)
        self.assertIn("unscaled waits: sleep(Duration::from_millis(50))", reintroduced.stderr)


if __name__ == "__main__":
    unittest.main()
