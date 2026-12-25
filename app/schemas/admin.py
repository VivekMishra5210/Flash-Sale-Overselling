import uuid

from pydantic import BaseModel, ConfigDict

from app.services.invariants import CheckStatus
from app.services.reconcile import Outcome


class RuntimeConfig(BaseModel):
    """Settings of the API process that answered. Benchmarks print these, because results mean
    little without them, and the client cannot know the server's environment."""

    strategy: str
    db_pool_size: int
    naive_race_delay_ms: int
    # Since the process started; None if the strategy never retries.
    conflicts: int | None
    retries: int | None
    # redis_lua: payments that only a repeated webhook could finish; None for the others.
    resumed_payments: int | None = None


class SnapshotOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    total_units: int
    per_customer_limit: int
    available: int
    held: int
    sold: int
    reservations: int
    held_units: int
    confirmed_units: int
    confirmed_reservations: int
    paid_orders: int
    paid_orders_matched: int
    captured_payments: int
    customers_over_limit: int
    ledger_available: int
    ledger_held: int
    ledger_sold: int
    stored_successes: int
    stored_successes_matched: int
    stored_checkouts: int
    stored_checkouts_matched: int
    interrupted_payments: int = 0
    promised_units: int
    oversold_units: int


class RedisOut(BaseModel):
    """`redis_lua`: the counters that decide. `waiting_events` are not in Postgres yet."""

    model_config = ConfigDict(from_attributes=True)

    available: int
    held: int
    sold: int
    waiting_events: int


class CheckOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    name: str
    status: CheckStatus
    detail: str


class DriftOut(BaseModel):
    """What the reconciler has found so far."""

    model_config = ConfigDict(from_attributes=True)

    paused: bool  # it is working on the sale, or needs a person; nothing is sold meanwhile
    repaired: int
    reported: int  # found, but not repaired
    dismissed: int  # false alarms


class ReconciledOut(BaseModel):
    sale_id: uuid.UUID
    outcome: Outcome


class InvariantsResponse(BaseModel):
    sale_id: uuid.UUID
    ok: bool
    snapshot: SnapshotOut
    checks: list[CheckOut]
    redis: RedisOut | None = None
    drift: DriftOut | None = None
    runtime: RuntimeConfig
