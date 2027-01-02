"""Regression tests for numeric business measures containing `card` or `phone`."""

from __future__ import annotations

import unittest

from exmergo_dex_core.explore.profile import PIICategory, classify_pii


class TestClassifyPiiNumericMeasures(unittest.TestCase):
    def test_numeric_measures_with_card_or_phone_are_not_flagged(self) -> None:
        cases = [
            ("card_fee_cents", "INTEGER"),
            ("phone_completion_bps", "INTEGER"),
            ("card_amount", "DECIMAL(10,2)"),
            ("card_cost", "BIGINT"),
            ("card_price", "DOUBLE"),
            ("card_discount_cents", "INTEGER"),
            ("card_approval_rate", "DOUBLE"),
            ("card_chargeback_pct", "FLOAT"),
            ("card_card_fee", "INTEGER"),
            ("phone_latency", "DOUBLE"),
            ("phone_duration", "INTEGER"),
            ("phone_opt_in_pct", "FLOAT"),
            ("phone_answer_rate", "DOUBLE"),
            ("phone_spend", "DECIMAL(12,2)"),
        ]
        for col, dtype in cases:
            with self.subTest(col=col, dtype=dtype):
                flag, _provisional = classify_pii(col, dtype)
                self.assertIsNone(
                    flag, f"Expected {col} ({dtype}) not to be flagged, got {flag}"
                )

    def test_identifiers_and_string_columns_remain_flagged(self) -> None:
        cases = [
            ("card_number", "VARCHAR", PIICategory.FINANCIAL),
            ("card_number", "BIGINT", PIICategory.FINANCIAL),
            ("cc_num", "VARCHAR", PIICategory.FINANCIAL),
            ("cc_num", "BIGINT", PIICategory.FINANCIAL),
            ("cc_num_fee", "INTEGER", PIICategory.FINANCIAL),
            ("card_cvv_cents", "INTEGER", PIICategory.FINANCIAL),
            ("iban_fee", "DECIMAL(10,2)", PIICategory.FINANCIAL),
            ("salary_total", "INTEGER", PIICategory.FINANCIAL),
            ("phone", "VARCHAR", PIICategory.PHONE),
            ("phone", "BIGINT", PIICategory.PHONE),
            ("phone_number", "VARCHAR", PIICategory.PHONE),
            ("phone_number", "BIGINT", PIICategory.PHONE),
            ("phone_msisdn_rate", "DOUBLE", PIICategory.PHONE),
            ("card_last4", "VARCHAR", PIICategory.FINANCIAL),
            ("card_fee_cents", "VARCHAR", PIICategory.FINANCIAL),
            ("phone_completion_bps", "TEXT", PIICategory.PHONE),
            ("card_fee_cents", "ARRAY<VARCHAR>", PIICategory.FINANCIAL),
            ("card_amount", "JSON", PIICategory.FINANCIAL),
            ("card_amount", "VARIANT", PIICategory.FINANCIAL),
            ("card_amount", "", PIICategory.FINANCIAL),
            ("phone_spend", "", PIICategory.PHONE),
        ]
        for col, dtype, expected_category in cases:
            with self.subTest(col=col, dtype=dtype):
                flag, _provisional = classify_pii(col, dtype)
                self.assertIsNotNone(flag, f"Expected {col} ({dtype}) to stay flagged")
                self.assertEqual(flag.category, expected_category)


if __name__ == "__main__":
    unittest.main()
