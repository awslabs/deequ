import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))  # lets the repo root run this file directly
from generate_kb import summarize_tier2


class SummarizeTier2Test(unittest.TestCase):

    def test_one_line_doc_keeps_text_and_following_declarations(self):
        out = summarize_tier2("/** Runs checks */\nclass VerificationSuite {\n  def run(): Unit = {}\n}\n")
        self.assertIn("  // Runs checks\n", out)
        self.assertIn("class VerificationSuite {", out)
        self.assertIn("def run()", out)

    def test_doc_closed_after_text_keeps_following_declarations(self):
        out = summarize_tier2("  /**\n    * Wraps the result\n    * to a failure metric */\n  private def metricFrom(\n")
        self.assertIn("  // Wraps the result", out)
        self.assertIn("private def metricFrom(", out)

    def test_multi_line_doc_keeps_text_on_its_opening_line(self):
        out = summarize_tier2("  /** Sums up 2 columns and then divides.\n    * The columns are numeric.\n    */\n  def run(): Unit\n")
        self.assertEqual(out, "  // Sums up 2 columns and then divides.\n  def run(): Unit")

    def test_empty_one_line_doc_keeps_following_declarations(self):
        out = summarize_tier2("/**/\nclass VerificationSuite {\n")
        self.assertEqual(out, "class VerificationSuite {")

    def test_doc_without_text_closed_before_trailing_text_adds_no_doc_line(self):
        out = summarize_tier2("  /**\n  */ @transient\n  def run(): Unit\n")
        self.assertEqual(out, "  def run(): Unit")

    def test_doc_closed_before_trailing_text_keeps_following_declarations(self):
        out = summarize_tier2("  /**\n    * Wraps the result */ // see s3://bucket/*\n  private def metricFrom(\n")
        self.assertIn("  // Wraps the result", out)
        self.assertIn("private def metricFrom(", out)

    def test_nested_comment_keeps_later_doc_prose_out_of_code(self):
        out = summarize_tier2(
            "  /**\n"
            "    * Runs the checks.\n"
            "    * {{{\n"
            "    *   /* one-line example */\n"
            "    *   /* multi-line\n"
            "    *    * example */\n"
            "    /** unstarred nested doc */\n"
            "    * }}}\n"
            "    * Then call def run with val names.\n"
            "    */\n"
            "  def run(): Unit\n"
        )
        self.assertEqual(out, "  // Runs the checks.\n  def run(): Unit")


if __name__ == "__main__":
    unittest.main()
