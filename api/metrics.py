from prometheus_client import Counter, Histogram, Gauge, Summary

payment_counter = Counter(
    "ledgerflow_payments_total",
    "Total payments processed",
    ["status", "currency"],
)

payment_latency = Histogram(
    "ledgerflow_payment_latency_seconds",
    "Payment processing latency",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5],
)

PAYMENT_IN_FLIGHT = Gauge(
    "ledgerflow_payments_in_flight",
    "Number of payments currently being processed",
)

ledger_write_latency = Histogram(
    "ledgerflow_ledger_write_latency_seconds",
    "PostgreSQL ledger write latency",
    buckets=[0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1],
)

recon_match_rate = Gauge(
    "ledgerflow_reconciliation_match_rate",
    "Latest reconciliation match rate",
    ["network"],
)

recon_discrepancies = Counter(
    "ledgerflow_reconciliation_discrepancies_total",
    "Total reconciliation discrepancies",
    ["network", "discrepancy_type"],
)

chargeback_counter = Counter(
    "ledgerflow_chargebacks_total",
    "Total chargebacks",
    ["state"],
)

chargeback_resolution_time = Summary(
    "ledgerflow_chargeback_resolution_seconds",
    "Chargeback resolution time",
)
