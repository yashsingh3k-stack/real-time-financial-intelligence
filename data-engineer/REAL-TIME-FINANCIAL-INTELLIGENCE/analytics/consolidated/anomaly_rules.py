#!/usr/bin/env python3
"""
Anomaly Detection Rules — Consolidated and Documented

Three independent, explainable detection rules:
  1. HIGH_VALUE_TRANSACTION — amount >= threshold (₹45,000)
  2. HIGH_CUSTOMER_ACTIVITY    — customer transaction count >= threshold (68)
  3. CUSTOMER_RELATIVE_HIGH   — amount > customer mean + 2*stddev (requires >=20 history)

Each rule is computed independently and produces a boolean flag plus a human-readable
reason string. Records may be flagged by multiple rules simultaneously.

This module is a pure-Python library (no Spark dependency) so the rule definitions,
thresholds, and documentation can be imported and tested without a Spark session.
"""

from dataclasses import dataclass, field
from typing import List


@dataclass(frozen=True)
class AnomalyRule:
    """Definition of a single anomaly detection rule."""
    name: str
    description: str
    threshold: float
    applies_to: str  # "transaction" | "customer" | "customer_relative"
    reason: str

    def matches(self, **kwargs) -> bool:
        """Return True when the rule fires for the given record/customer stats."""
        raise NotImplementedError

    def reason_for(self) -> str:
        return self.reason


# ---------------------------------------------------------------------------
# Rule 1: High-Value Transactions
# ---------------------------------------------------------------------------
class HighValueTransactionRule:
    """Flag transactions whose amount is at or above the high-value threshold."""

    name = "HIGH_VALUE_TRANSACTION"
    description = "Transaction amount at or above the high-value threshold"
    applies_to = "transaction"
    AMOUNT_THRESHOLD = 45000.0

    def matches(self, amount: float) -> bool:
        return amount is not None and amount >= self.AMOUNT_THRESHOLD

    def reason_for(self) -> str:
        return self.name

    def __repr__(self):
        return f"HighValueTransactionRule(threshold={self.AMOUNT_THRESHOLD})"


# ---------------------------------------------------------------------------
# Rule 2: High-Activity Customers
# ---------------------------------------------------------------------------
class HighActivityCustomerRule:
    """Flag customers whose transaction count is at or above the activity threshold."""

    name = "HIGH_CUSTOMER_ACTIVITY"
    description = "Customer transaction count at or above the high-activity threshold"
    applies_to = "customer"
    COUNT_THRESHOLD = 68

    def matches(self, transaction_count: int) -> bool:
        return transaction_count is not None and transaction_count >= self.COUNT_THRESHOLD

    def reason_for(self) -> str:
        return self.name

    def __repr__(self):
        return f"HighActivityCustomerRule(threshold={self.COUNT_THRESHOLD})"


# ---------------------------------------------------------------------------
# Rule 3: Customer-Relative High Amounts
# ---------------------------------------------------------------------------
class CustomerRelativeHighAmountRule:
    """
    Flag transactions whose amount exceeds the customer's historical mean
    by more than 2 standard deviations. Requires a minimum history of 20
    transactions to avoid false positives from sparse data.
    """

    name = "CUSTOMER_RELATIVE_HIGH_AMOUNT"
    description = (
        "Amount above customer-specific mean + 2*stddev "
        "(requires >= 20 historical transactions)"
    )
    applies_to = "customer_relative"
    MIN_HISTORY = 20
    STDDEV_MULTIPLIER = 2.0

    def matches(self, amount: float, customer_mean: float, customer_stddev: float,
                history_count: int) -> bool:
        if (amount is None or customer_mean is None or customer_stddev is None
                or history_count is None):
            return False
        if history_count < self.MIN_HISTORY:
            return False
        if customer_stddev <= 0:
            return False
        return amount > (customer_mean + self.STDDEV_MULTIPLIER * customer_stddev)

    def reason_for(self) -> str:
        return self.name

    def __repr__(self):
        return (
            f"CustomerRelativeHighAmountRule(min_history={self.MIN_HISTORY}, "
            f"stddev_multiplier={self.STDDEV_MULTIPLIER})"
        )


# ---------------------------------------------------------------------------
# Rule registry
# ---------------------------------------------------------------------------
ALL_RULES: List = [
    HighValueTransactionRule(),
    HighActivityCustomerRule(),
    CustomerRelativeHighAmountRule(),
]

RULE_NAMES = [r.name for r in ALL_RULES]

ANOMALY_RULE_CONFIG = {
    "high_value_transactions": {
        "threshold": 45000.0,
        "description": "Transaction amount >= ₹45,000",
    },
    "high_activity_customers": {
        "threshold": 68,
        "description": "Customer with >= 68 transactions",
    },
    "customer_relative_high_amounts": {
        "min_history": 20,
        "stddev_multiplier": 2.0,
        "description": "Amount > customer mean + 2*stddev (min 20 history)",
    },
}


def get_rule(name: str):
    """Return the rule instance matching the given name, or None."""
    for rule in ALL_RULES:
        if rule.name == name:
            return rule
    return None


def document_rules() -> str:
    """Return a human-readable description of all anomaly detection rules."""
    lines = ["Anomaly Detection Rules", "=" * 40, ""]
    for rule in ALL_RULES:
        lines.append(f"Rule: {rule.name}")
        lines.append(f"  Description: {rule.description}")
        lines.append(f"  Applies to: {rule.applies_to}")
        if hasattr(rule, 'AMOUNT_THRESHOLD'):
            lines.append(f"  Threshold: amount >= ₹{rule.AMOUNT_THRESHOLD:,.0f}")
        if hasattr(rule, 'COUNT_THRESHOLD'):
            lines.append(f"  Threshold: count >= {rule.COUNT_THRESHOLD}")
        if hasattr(rule, 'MIN_HISTORY'):
            lines.append(f"  Threshold: history >= {rule.MIN_HISTORY}, amount > mean + {rule.STDDEV_MULTIPLIER}*stddev")
        lines.append("")
    return "\n".join(lines)


if __name__ == "__main__":
    print(document_rules())