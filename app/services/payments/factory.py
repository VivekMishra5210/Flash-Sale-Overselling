import httpx

from app.config import Settings
from app.services.payments.base import PaymentProvider
from app.services.payments.mock import MockProvider


def create_provider(settings: Settings) -> PaymentProvider:
    return MockProvider(
        httpx.AsyncClient(base_url=settings.mock_payment_url),
        settings.payment_timeout_s,
        settings.mock_webhook_secret.get_secret_value(),
    )
