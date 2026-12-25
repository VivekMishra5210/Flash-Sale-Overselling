"""Provider keys must never reach a log, whatever fails and however much is logged."""

import uuid

import httpx
import pytest
import structlog
from pydantic import SecretStr

from app.config import Settings
from app.core.logging import configure_logging
from app.services.payments.base import InvalidSignature, PaymentProviderError
from app.services.payments.factory import create_provider
from app.services.payments.razorpay import API_URL, RazorpayProvider

SECRET, WEBHOOK_SECRET = "key-secret-7f3a", "webhook-secret-91bc"


@pytest.mark.parametrize("json_logs", [True, False])
async def test_failures_at_debug_level_do_not_reveal_secrets(
    capfd: pytest.CaptureFixture[str], json_logs: bool
) -> None:
    configure_logging("DEBUG", json_logs)
    logger = structlog.stdlib.get_logger("test")
    try:
        with pytest.raises(ValueError) as refused:  # its frame has both secrets as variables
            create_provider(
                Settings(
                    environment="test",
                    payment_provider="razorpay",
                    razorpay_key_id="rzp_live_x",
                    razorpay_key_secret=SecretStr(SECRET),
                    razorpay_webhook_secret=SecretStr(WEBHOOK_SECRET),
                )
            )
        logger.error("tick_failed", exc_info=refused.value)

        def fail(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("down", request=request)

        provider = RazorpayProvider(
            httpx.AsyncClient(base_url=API_URL, transport=httpx.MockTransport(fail)),
            1,
            key_id="rzp_test_x",
            key_secret=SECRET,
            webhook_secret=WEBHOOK_SECRET,
        )
        with pytest.raises(PaymentProviderError) as down:
            await provider.create_order(uuid.uuid4(), 100, "INR")
        logger.error("tick_failed", exc_info=down.value)
        with pytest.raises(InvalidSignature) as forged:
            provider.parse_webhook({}, b"{}")
        logger.error("tick_failed", exc_info=forged.value)
    finally:
        configure_logging("INFO", True)
    out, err = capfd.readouterr()
    logged = out + err
    assert logged.count("tick_failed") == 3
    for secret in (SECRET, WEBHOOK_SECRET):
        assert secret not in logged
