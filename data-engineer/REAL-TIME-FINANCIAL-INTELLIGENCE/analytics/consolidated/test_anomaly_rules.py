#!/usr/bin/env python3
"""
Unit tests for consolidated anomaly rules.

Tests each rule's boundary conditions, null handling, and expected behavior
using small synthetic datasets.
"""

import pytest
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from anomaly_rules import (
    HighValueTransactionRule,
    HighActivityCustomerRule,
    CustomerRelativeHighAmountRule,
    get_rule,
    RULE_NAMES,
    ANOMALY_RULE_CONFIG,
)


class TestHighValueTransactionRule:
    """Tests for HIGH_VALUE_TRANSACTION rule."""

    def setup_method(self):
        self.rule = HighValueTransactionRule()

    def test_threshold_exact(self):
        """Amount exactly at threshold should trigger."""
        assert self.rule.matches(45000.0) is True

    def test_threshold_above(self):
        """Amount above threshold should trigger."""
        assert self.rule.matches(45001.0) is True

    def test_threshold_below(self):
        """Amount below threshold should not trigger."""
        assert self.rule.matches(44999.99) is False

    def test_zero_amount(self):
        """Zero amount should not trigger."""
        assert self.rule.matches(0.0) is False

    def test_negative_amount(self):
        """Negative amount should not trigger (invalid data)."""
        assert self.rule.matches(-100.0) is False

    def test_none_amount(self):
        """None amount should not trigger."""
        assert self.rule.matches(None) is False

    def test_max_amount(self):
        """Maximum valid amount should trigger."""
        assert self.rule.matches(50000.0) is True

    def test_name_and_repr(self):
        """Rule name and representation."""
        assert self.rule.name == "HIGH_VALUE_TRANSACTION"
        assert "45000" in repr(self.rule)


class TestHighActivityCustomerRule:
    """Tests for HIGH_CUSTOMER_ACTIVITY rule."""

    def setup_method(self):
        self.rule = HighActivityCustomerRule()

    def test_threshold_exact(self):
        """Count exactly at threshold should trigger."""
        assert self.rule.matches(68) is True

    def test_threshold_above(self):
        """Count above threshold should trigger."""
        assert self.rule.matches(69) is True

    def test_threshold_below(self):
        """Count below threshold should not trigger."""
        assert self.rule.matches(67) is False

    def test_zero_count(self):
        """Zero count should not trigger."""
        assert self.rule.matches(0) is False

    def test_negative_count(self):
        """Negative count should not trigger."""
        assert self.rule.matches(-1) is False

    def test_none_count(self):
        """None count should not trigger."""
        assert self.rule.matches(None) is False

    def test_name_and_repr(self):
        """Rule name and representation."""
        assert self.rule.name == "HIGH_CUSTOMER_ACTIVITY"
        assert "68" in repr(self.rule)


class TestCustomerRelativeHighAmountRule:
    """Tests for CUSTOMER_RELATIVE_HIGH_AMOUNT rule."""

    def setup_method(self):
        self.rule = CustomerRelativeHighAmountRule()

    def test_insufficient_history(self):
        """History count below MIN_HISTORY should not trigger."""
        # history_count = 19 < 20
        assert self.rule.matches(
            amount=50000.0,
            customer_mean=10000.0,
            customer_stddev=5000.0,
            history_count=19,
        ) is False

    def test_min_history_exact(self):
        """History count exactly at MIN_HISTORY should be evaluated."""
        # history_count = 20, amount = mean + 2*stddev + 1
        # threshold = 10000 + 2*5000 = 20000
        # amount = 20001 > 20000
        assert self.rule.matches(
            amount=20001.0,
            customer_mean=10000.0,
            customer_stddev=5000.0,
            history_count=20,
        ) is True

    def test_zero_stddev(self):
        """Zero standard deviation should not trigger (no variance)."""
        assert self.rule.matches(
            amount=15000.0,
            customer_mean=10000.0,
            customer_stddev=0.0,
            history_count=20,
        ) is False

    def test_negative_stddev(self):
        """Negative standard deviation should not trigger."""
        assert self.rule.matches(
            amount=15000.0,
            customer_mean=10000.0,
            customer_stddev=-1.0,
            history_count=20,
        ) is False

    def test_none_stddev(self):
        """None standard deviation should not trigger."""
        assert self.rule.matches(
            amount=15000.0,
            customer_mean=10000.0,
            customer_stddev=None,
            history_count=20,
        ) is False

    def test_none_amount(self):
        """None amount should not trigger."""
        assert self.rule.matches(
            amount=None,
            customer_mean=10000.0,
            customer_stddev=5000.0,
            history_count=20,
        ) is False

    def test_none_mean(self):
        """None mean should not trigger."""
        assert self.rule.matches(
            amount=15000.0,
            customer_mean=None,
            customer_stddev=5000.0,
            history_count=20,
        ) is False

    def test_amount_at_threshold(self):
        """Amount exactly at mean + 2*stddev should NOT trigger (strict >)."""
        # threshold = 10000 + 2*5000 = 20000
        assert self.rule.matches(
            amount=20000.0,
            customer_mean=10000.0,
            customer_stddev=5000.0,
            history_count=20,
        ) is False

    def test_amount_above_threshold(self):
        """Amount above mean + 2*stddev should trigger."""
        assert self.rule.matches(
            amount=20001.0,
            customer_mean=10000.0,
            customer_stddev=5000.0,
            history_count=20,
        ) is True

    def test_amount_below_threshold(self):
        """Amount below mean + 2*stddev should not trigger."""
        assert self.rule.matches(
            amount=19999.0,
            customer_mean=10000.0,
            customer_stddev=5000.0,
            history_count=20,
        ) is False

    def test_large_history(self):
        """Rule should work with large history counts."""
        assert self.rule.matches(
            amount=30000.0,
            customer_mean=10000.0,
            customer_stddev=5000.0,
            history_count=1000,
        ) is True

    def test_name_and_repr(self):
        """Rule name and representation."""
        assert self.rule.name == "CUSTOMER_RELATIVE_HIGH_AMOUNT"
        assert "20" in repr(self.rule)
        assert "2.0" in repr(self.rule)


class TestRuleRegistry:
    """Tests for rule registry and configuration."""

    def test_all_rules_present(self):
        """All three rules should be in registry."""
        assert len(RULE_NAMES) == 3
        assert "HIGH_VALUE_TRANSACTION" in RULE_NAMES
        assert "HIGH_CUSTOMER_ACTIVITY" in RULE_NAMES
        assert "CUSTOMER_RELATIVE_HIGH_AMOUNT" in RULE_NAMES

    def test_get_rule_by_name(self):
        """get_rule should return correct rule instance."""
        hv = get_rule("HIGH_VALUE_TRANSACTION")
        assert hv is not None
        assert hv.name == "HIGH_VALUE_TRANSACTION"

        ha = get_rule("HIGH_CUSTOMER_ACTIVITY")
        assert ha is not None
        assert ha.name == "HIGH_CUSTOMER_ACTIVITY"

        cr = get_rule("CUSTOMER_RELATIVE_HIGH_AMOUNT")
        assert cr is not None
        assert cr.name == "CUSTOMER_RELATIVE_HIGH_AMOUNT"

    def test_get_unknown_rule(self):
        """get_rule should return None for unknown names."""
        assert get_rule("UNKNOWN_RULE") is None
        assert get_rule("") is None

    def test_config_matches_rules(self):
        """ANOMALY_RULE_CONFIG should match rule thresholds."""
        assert ANOMALY_RULE_CONFIG["high_value_transactions"]["threshold"] == 45000.0
        assert ANOMALY_RULE_CONFIG["high_activity_customers"]["threshold"] == 68
        assert ANOMALY_RULE_CONFIG["customer_relative_high_amounts"]["min_history"] == 20
        assert ANOMALY_RULE_CONFIG["customer_relative_high_amounts"]["stddev_multiplier"] == 2.0


class TestDocumentation:
    """Tests for rule documentation."""

    def test_document_rules(self):
        """document_rules should produce readable output."""
        from anomaly_rules import document_rules
        doc = document_rules()
        assert "HIGH_VALUE_TRANSACTION" in doc
        assert "HIGH_CUSTOMER_ACTIVITY" in doc
        assert "CUSTOMER_RELATIVE_HIGH_AMOUNT" in doc
        # Threshold is formatted with thousands separator (₹45,000)
        assert "45,000" in doc
        assert "68" in doc
        assert "20" in doc


if __name__ == "__main__":
    pytest.main([__file__, "-v"])