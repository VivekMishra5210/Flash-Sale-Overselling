"""Chooses the provider when the API or the reconciler starts, and refuses unsafe settings. Checked
here and not in `Settings`, because the other workers load those too and get no payment secrets."""

import httpx

from app.config import Settings
from app.services.payments.base import PaymentProvider
from app.services.payments.mock import MockProvider
from app.services.payments.razorpay import API_URL, RazorpayProvider


def create_provider(settings: Settings, *, receives_webhooks: bool = True) -> PaymentProvider:
    """The reconciler receives no webhooks, so it neither gets nor needs their secret."""
    match settings.payment_provider:
        case "mock":
            # Its secret is public, so anyone could send "paid" webhooks.
            if settings.environment == "prod":
                raise ValueError("PAYMENT_PROVIDER=mock is not allowed when ENVIRONMENT=prod")
            return MockProvider(
                httpx.AsyncClient(base_url=settings.mock_payment_url),
                settings.payment_timeout_s,
                settings.mock_webhook_secret.get_secret_value(),
            )
        case "razorpay":
            key_id = settings.razorpay_key_id
            key_secret = settings.razorpay_key_secret.get_secret_value()
            webhook_secret = settings.razorpay_webhook_secret.get_secret_value()
            if not (key_id.strip() and key_secret.strip()):
                raise ValueError(
                    "PAYMENT_PROVIDER=razorpay needs RAZORPAY_KEY_ID and RAZORPAY_KEY_SECRET"
                )
            # With an empty webhook secret anyone could sign.
            if receives_webhooks and not webhook_secret.strip():
                raise ValueError("PAYMENT_PROVIDER=razorpay needs RAZORPAY_WEBHOOK_SECRET")
            if settings.environment != "prod" and key_id.startswith("rzp_live_"):
                raise ValueError("a live Razorpay key is only allowed when ENVIRONMENT=prod")
            return RazorpayProvider(
                httpx.AsyncClient(base_url=API_URL),
                settings.payment_timeout_s,
                key_id=key_id,
                key_secret=key_secret,
                webhook_secret=webhook_secret if receives_webhooks else "",
            )
