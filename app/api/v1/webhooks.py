from fastapi import APIRouter, Request

from app.api.deps import PaymentsDep, SessionDep, StrategyDep
from app.services.payments import webhooks

router = APIRouter(prefix="/v1/webhooks", tags=["webhooks"])


@router.post("/payments/{provider}", status_code=204)
async def payment_webhook(
    provider: str,
    request: Request,
    session: SessionDep,
    strategy: StrategyDep,
    payments: PaymentsDep,
) -> None:
    # The raw bytes: the signature is over exactly what was sent, not over the parsed JSON.
    await webhooks.receive_webhook(
        session,
        strategy,
        payments,
        provider_name=provider,
        headers=request.headers,
        body=await request.body(),
    )
