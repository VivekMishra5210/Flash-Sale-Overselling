"""Secrets must never reach a log, whatever fails and however much is logged. The formatter could
add the local variables of every frame of an exception; here such a frame holds a secret."""

import uuid

import httpx
import pytest
import structlog
from pydantic import SecretStr

from app.config import Settings
from app.core.logging import configure_logging
from app.services.payments.base import InvalidSignature, PaymentProviderError
from app.services.payments.factory import create_provider
from app.services.payments.mock import MockProvider

SECRET, WEBHOOK_SECRET = "gateway-secret-7f3a", "webhook-secret-91bc"


def fail_with_a_secret_at_hand(secret: str) -> None:
    raise ValueError(f"refused after {len(secret)} characters")


@pytest.mark.parametrize("json_logs", [True, False])
async def test_failures_at_debug_level_do_not_reveal_secrets(
    capfd: pytest.CaptureFixture[str], json_logs: bool
) -> None:
    configure_logging("DEBUG", json_logs)
    logger = structlog.stdlib.get_logger("test")
    try:
        with pytest.raises(ValueError) as refused:
            fail_with_a_secret_at_hand(SECRET)
        logger.error("tick_failed", exc_info=refused.value)

        with pytest.raises(ValueError) as unsafe:
            create_provider(
                Settings(environment="prod", mock_webhook_secret=SecretStr(WEBHOOK_SECRET))
            )
        logger.error("tick_failed", exc_info=unsafe.value)

        def fail(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("down", request=request)

        provider = MockProvider(
            httpx.AsyncClient(base_url="http://provider", transport=httpx.MockTransport(fail)),
            1,
            WEBHOOK_SECRET,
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
    assert logged.count("tick_failed") == 4
    for secret in (SECRET, WEBHOOK_SECRET):
        assert secret not in logged
