"""
Mailgun integration for reconciliation discrepancy threshold alerts.
"""
import logging
import requests
from api.config import get_settings

logger = logging.getLogger("ledgerflow.alerting")


def send_alert_email(subject: str, body: str) -> bool:
    settings = get_settings()
    if settings.mailgun_api_key == "dummy-key":
        logger.info("Mailgun not configured — skipping alert email: %s", subject)
        return False

    try:
        response = requests.post(
            f"https://api.mailgun.net/v3/{settings.mailgun_domain}/messages",
            auth=("api", settings.mailgun_api_key),
            data={
                "from": f"LedgerFlow Alerts <alerts@{settings.mailgun_domain}>",
                "to": settings.alert_email,
                "subject": subject,
                "text": body,
            },
            timeout=10,
        )
        response.raise_for_status()
        logger.info("Alert email sent: %s", subject)
        return True
    except Exception as exc:
        logger.error("Failed to send alert email: %s", exc)
        return False


def send_reconciliation_alert(
    network: str,
    run_id: str,
    match_rate: float,
    discrepancy_count: int,
    threshold: float,
) -> None:
    miss_rate = 1.0 - match_rate
    subject = f"[LedgerFlow ALERT] Reconciliation miss rate {miss_rate:.4%} exceeds threshold"
    body = (
        f"Reconciliation Alert\n"
        f"====================\n"
        f"Network:           {network}\n"
        f"Run ID:            {run_id}\n"
        f"Match Rate:        {match_rate:.4%}\n"
        f"Miss Rate:         {miss_rate:.4%} (threshold: {threshold:.4%})\n"
        f"Discrepancies:     {discrepancy_count}\n\n"
        f"Please review the discrepancies at:\n"
        f"  GET /reconciliation/runs/{run_id}/discrepancies\n"
    )
    send_alert_email(subject, body)
