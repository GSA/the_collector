"""Unit tests for the shared JQL/CQL ORDER BY splitter and quoted-literal masking."""

from __future__ import annotations

import unittest

from collector.orderby import mask_quoted_literals, split_order_by


class SplitOrderByTests(unittest.TestCase):
    def test_splits_trailing_order_by(self) -> None:
        self.assertEqual(split_order_by("(a = 1) ORDER BY b"), ("(a = 1)", "b"))
        self.assertEqual(split_order_by("a = 1 order   by b DESC"), ("a = 1", "b DESC"))
        self.assertEqual(split_order_by("a = 1"), ("a = 1", None))
        self.assertEqual(split_order_by("a = 1 ORDER BY"), ("a = 1", None))

    def test_parenthesized_order_by_is_not_outermost(self) -> None:
        nested = "(status = Open ORDER BY created)"
        self.assertEqual(split_order_by(nested), (nested, None))

    def test_quoted_order_by_is_not_split(self) -> None:
        query = 'summary ~ "Check ORDER BY clause" ORDER BY priority DESC'
        self.assertEqual(split_order_by(query), ('summary ~ "Check ORDER BY clause"', "priority DESC"))

    def test_mask_blanks_literal_interiors_and_preserves_indices(self) -> None:
        query = "a = 'x ORDER BY y' AND b = \"q\\\"z\""
        masked = mask_quoted_literals(query)
        self.assertEqual(len(masked), len(query))
        self.assertNotIn("ORDER", masked)
        self.assertTrue(masked.startswith("a = '"))
        self.assertIn("AND b =", masked)


if __name__ == "__main__":
    unittest.main()
