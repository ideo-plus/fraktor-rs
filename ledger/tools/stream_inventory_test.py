#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for stream_inventory case extraction across the 6 patterns ledger_scala_cases misses."""
from __future__ import annotations

import pathlib
import sys
import unittest

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from stream_inventory_specs import inspect_spec_text, parse_stream_java, parse_stream_scala  # noqa: E402


class StreamInventoryCaseExtractionTest(unittest.TestCase):
    def test_standard_must_in_is_legacy_verified(self) -> None:
        src = '''
class SimpleSpec extends StreamSpec {
  "A Flow" must {
    "map elements" in {
      1 + 1 should ===(2)
    }
    "filter elements" in {
      true should ===(true)
    }
  }
}
'''
        info = inspect_spec_text("stream-tests/src/test/scala/SimpleSpec.scala", src)
        self.assertEqual(info["case_count"], 2)
        self.assertTrue(info["legacy_accounted"])
        self.assertEqual(info["legacy_case_count"], 2)
        self.assertTrue(info["legacy_verified"])

    def test_1_triple_quoted_strings_counted_but_legacy_unverified(self) -> None:
        src = '''
class TripleQuoteSpec extends StreamSpec {
  val conf =
    """
      |pekko.stream.materializer.max-input-buffer-size = 16
    """.stripMargin

  "Config" must {
    "parse triple quotes" in {
      conf.nonEmpty should ===(true)
    }
    "handle second case" in {
      1 should ===(1)
    }
  }
}
'''
        info = inspect_spec_text("stream-tests/src/test/scala/TripleQuoteSpec.scala", src)
        self.assertEqual(info["case_count"], 2)
        self.assertFalse(info["legacy_accounted"])
        self.assertFalse(info["legacy_verified"])

    def test_2_should_block_counted_but_legacy_unverified(self) -> None:
        src = '''
class TypedStreamSpec extends AnyWordSpec {
  "ActorFlow" should {
    "ask a typed actor" in {
      ok()
    }
    "fail on timeout" in {
      ok()
    }
  }
}
'''
        info = inspect_spec_text("stream-typed/src/test/scala/TypedStreamSpec.scala", src)
        self.assertEqual(info["case_count"], 2)
        self.assertEqual(
            info["cases"],
            ["ActorFlow should :: ask a typed actor", "ActorFlow should :: fail on timeout"],
        )
        self.assertFalse(info["legacy_accounted"])
        self.assertFalse(info["legacy_verified"])

    def test_3_in_expr_and_pending_counted_but_legacy_unverified(self) -> None:
        src = '''
class FixtureInSpec extends StreamSpec {
  "Stage" must {
    "stop cleanly" in assertAllStagesStopped {
      ok()
    }
    "run with setup" in new TestSetup {
      ok()
    }
    "be pending" in pending
  }
}
'''
        info = inspect_spec_text("stream-tests/src/test/scala/FixtureInSpec.scala", src)
        self.assertEqual(info["case_count"], 3)
        self.assertIn("pending_case", info["dynamic_flags"])
        self.assertFalse(info["legacy_accounted"])
        self.assertFalse(info["legacy_verified"])

    def test_4_interpolated_loop_catches_legacy_silent_zero_false_positive(self) -> None:
        src = '''
class GraphInterpreterPortsSpec extends StreamSpec {
  "Port states" must {
    for (chasing <- List(false, true)) {
      s"properly transition on push and pull (chasing = $chasing)" in new PortTestSetup(chasing) {
        ok()
      }
    }
  }
}
'''
        info = inspect_spec_text("stream-tests/src/test/scala/GraphInterpreterPortsSpec.scala", src)
        self.assertEqual(info["case_count"], 1)
        self.assertIn("has_loop", info["dynamic_flags"])
        self.assertIn("interpolated_case", info["dynamic_flags"])
        self.assertTrue(info["legacy_accounted"])
        self.assertEqual(info["legacy_case_count"], 0)
        self.assertFalse(info["legacy_verified"])

    def test_5_java_junit5_annotations_counted_and_legacy_unverified(self) -> None:
        src = '''
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;

public class SourceSampleTest extends StreamTestJupiter {
  @Test
  public void mustMapElements() {
  }

  @ParameterizedTest
  void mustFilterElements(int n) {
  }
}
'''
        parsed = parse_stream_java(src)
        self.assertEqual(parsed["case_count"], 2)
        self.assertEqual(parsed["cases"], ["mustMapElements", "mustFilterElements"])
        info = inspect_spec_text("stream-tests/src/test/java/SourceSampleTest.java", src)
        self.assertIsNone(info["legacy_accounted"])
        self.assertFalse(info["legacy_verified"])

    def test_6_tck_inherited_suite_reports_zero_and_tck_base(self) -> None:
        src = '''
package org.apache.pekko.stream.tck

class MapTest extends PekkoIdentityProcessorVerification[Int] {
  override def createIdentityProcessor(maxBufferSize: Int) = ???
  override def createElement(element: Int): Int = element
}
'''
        parsed = parse_stream_scala(src)
        self.assertEqual(parsed["case_count"], 0)
        self.assertEqual(parsed["tck_base"], "PekkoIdentityProcessorVerification")
        info = inspect_spec_text("stream-tests-tck/src/test/scala/MapTest.scala", src)
        self.assertFalse(info["legacy_verified"])


if __name__ == "__main__":
    unittest.main()
