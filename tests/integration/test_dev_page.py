import httpx
import pytest
from pydantic import SecretStr

from app.config import Settings
from tests.conftest import ClientFactory
from tests.payments import FakeProvider


@pytest.mark.parametrize("environment", ["test", "ci", "prod"])
async def test_page_does_not_exist_outside_dev(
    client_factory: ClientFactory, settings: Settings, environment: str
) -> None:
    other = settings.model_copy(update={"environment": environment})
    async with client_factory(other, FakeProvider()) as client:
        assert (await client.get("/dev/checkout")).status_code == 404


async def test_page_contains_no_secret(client_factory: ClientFactory, settings: Settings) -> None:
    dev = settings.model_copy(
        update={
            "environment": "dev",
            "razorpay_key_id": "rzp_test_id",
            "razorpay_key_secret": SecretStr("the-key-secret"),
            "razorpay_webhook_secret": SecretStr("the-webhook-secret"),
        }
    )
    async with client_factory(dev, FakeProvider()) as client:
        page: httpx.Response = await client.get("/dev/checkout")
    assert page.status_code == 200
    assert page.headers["content-type"].startswith("text/html")
    assert "checkout.razorpay.com" in page.text
    for secret in ("the-key-secret", "the-webhook-secret", "test-admin-token"):
        assert secret not in page.text
