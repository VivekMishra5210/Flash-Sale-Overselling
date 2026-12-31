"""Creates the payment provider when the API or the reconciler starts, and refuses unsafe settings.
Checked here and not in `Settings`, because the other workers load those too.

There is only the mock gateway; a real one is out of scope. It would be created here."""

import httpx

from app.config import Settings
from app.services.payments.base import PaymentProvider
from app.services.payments.mock import MockProvider


def create_provider(settings: Settings) -> PaymentProvider:
    # The mock's secret is public, so anyone could send "paid" webhooks.
    if settings.environment == "prod":
        raise ValueError("the mock payment gateway is not allowed when ENVIRONMENT=prod")
    secret = settings.mock_webhook_secret.get_secret_value()
    if not secret.strip():  # with an empty one, nobody would even have to look it up
        raise ValueError("MOCK_WEBHOOK_SECRET must not be empty")
    return MockProvider(
        httpx.AsyncClient(base_url=settings.mock_payment_url), settings.payment_timeout_s, secret
    )
