# ADR-0001: Inventory strategies behind one interface; the service owns the transaction

Status: accepted (2026-12-18, Phase 1)

## Context
The project compares several ways to take stock under concurrency (`naive` → `redis_lua`) with the same
API and the same load test. The reserve endpoint must not know which one is running. Later phases also need
other rows written atomically with the counter change: the ledger (Phase 3), the idempotency key with its
stored response (Phase 4) and the outbox (Phase 5).

## Decision
1. Every strategy implements the `InventoryStrategy` protocol (`app/strategies/base.py`).
   `INVENTORY_STRATEGY` selects one at startup through `app/strategies/factory.py`.
2. The **service** opens the transaction and passes its session in. A strategy never commits or rolls back.
3. Expected outcomes (`Reserved`, `SoldOut`, `CustomerLimitReached`, `Conflict`) are return values. The
   service turns them into HTTP errors, so strategies know nothing about HTTP.
4. The protocol only has the methods in use (`warm`, `reserve`). `release`, `commit_sale` and `expire_due`
   are added in the phases that first need them.

## Alternatives
- **Each strategy opens its own transaction.** Simpler for `local_lock` and `redis_lua`, but the idempotency
  row and the reservation could then commit separately, and a crash between them would break I7.
- **`if strategy == ...` branches in the service.** Mixes the algorithms and makes them hard to test alone.
- **Exceptions for sold out and similar.** These are normal results of a flash sale, not failures, and return
  types let mypy check that every case is handled.

## Consequences
- The transaction boundary is visible in one place (`app/services/reservations.py`).
- `local_lock` must keep its lock until **after** the commit; otherwise the next request reads stock that is
  not committed yet. The lock therefore cannot live only inside `reserve()`; Phase 2 adds a hook around the
  transaction.
- `optimistic` retries inside one transaction. That works under READ COMMITTED, where each statement sees the
  latest committed data ([PostgreSQL docs](https://www.postgresql.org/docs/16/transaction-iso.html)).
- `redis_lua` (Phase 6) receives a session it does not need for the reservation itself. Accepted to keep one
  interface.
