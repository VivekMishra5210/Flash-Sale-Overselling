# ADR-0006: Finding and repairing drift; publishing events at least once

Status: accepted (2026-12-25, Phase 7). Amends ADR-0002 and ADR-0004.

## Context
Redis, Postgres and the payment provider share no transaction. ADR-0002 makes every single crash repeatable, but three things were left open: Redis can lose
data, a webhook can stay away for good, and nobody published the outbox. Until now a sale whose stock was missing in Redis stopped for ever.

## Decision

### 1. Postgres can prove every promise
A buyer hears `201` only after the answer is committed with their idempotency key, including reservation id, quantity and deadline. So a reservation that both Redis and
its stream have lost can still be rebuilt. **This is a second reason why the lease stays in Postgres (D50).** A release now also writes its row in Postgres before it answers.

### 2. Lag is calculated, not guessed
`stream_persister` saves the id of the last entry it applied, per epoch, in the transaction that applies it (`stream_positions`). A check then:
1. takes the persister's lock, so Postgres stands still (selling goes on);
2. reads the Redis counters and the stream's last id in one script;
3. adds the events between the two positions to the Postgres counters.

The result must equal Redis to the unit. No waiting time or tolerance hides a mistake, and a slow persister is never a false alarm.
Totals can agree while single reservations do not, for example when Redis restarts with an older state. So each reservation is compared too: once a minute, and at once when
Redis's `run_id` shows a restart.

### 3. One repair for Redis: pause, look again, rebuild under a new epoch
| Step | What | If the process dies here |
|---|---|---|
| Pause | Set `sales.stock_paused_at`, commit; then lock the sale row once, to wait for requests under way | Paused; the next round continues |
| Look again | No drift any more: resume, `DISMISSED` | Paused |
| Ask | Redis, and the provider (10 s at most), what was sold | Paused |
| Postgres | One transaction: missing reservations and ledger rows, counters, new `stock_epoch` | Paused, Redis has no stock of the new epoch: the next round rebuilds again |
| Redis | Delete old stock, write the reservations, **last** the counters | The same |
| Resume | Only after one more check without drift | Paused; the next round finds nothing and resumes |

**The fence.** The dangerous request took its unit from the old stock and saves its `201` after we have counted. So reserve, checkout, release and payment check
epoch and pause in the transaction that saves their result, with `FOR KEY SHARE` on the sale. Buyers do not block each other; only the pause's `FOR UPDATE` conflicts.

**One reconciler per sale**, by a session advisory lock on the connection that also does the writes. If the connection is lost, so are lock and writes. What a replaced
reconciler can still do is write to Redis; the script refuses if a newer stock exists.

### 4. What wins
- **Sold wins**, whoever says it: a `CONFIRMED` row, a ledger row, Redis, or the provider for the exact amount.
- One exception: Postgres says the hold ended. Its units may be sold again already, so its payment counts as late (ADR-0004).
- `available` is never corrected. It is always the total minus held and sold.
- More promised than exists: report, stay paused. Unpaid holds run out and may make room; otherwise a person decides.

### 5. The ledger is only added to
What really happened gets its real row; the unique index stops a second one. What cannot be explained becomes one `ADJUSTED` row. Every finding is a row in `drift_reports`.

### 6. Postgres strategies
The reservations win and the counters follow, under the row lock of `inventory`, which every writer needs; no pause. **`naive` and `local_lock` are only reported**: a repair
would hide the bug they exist to show. An oversold sale is only reported under any strategy.

### 7. Asking the provider
Every unpaid order whose hold is over is asked about after 1, 2, 4 … minutes, at most 6 hours apart. The answer goes through the same function as a webhook. The questions are asked with a timeout and
without an open transaction. After 48 hours the order gets a `review_reason`:

| Reason | Meaning |
|---|---|
| `sold_without_payment` | Redis sold the unit after a signed webhook, but the provider has no money. The unit stays sold |
| `provider_silent` | It could not be asked, so money may have been taken |
| `no_payment_found` | Normally a buyer who just did not pay |

The reconciler gets the provider's API key but not the webhook secret, and refuses every webhook.

### 8. The outbox: at least once
`outbox_relay` publishes, then marks. If it dies in between, the event is published again. Consumers save `event_id` in the transaction of their effect and skip ids they know. Order is not promised:
ids are given at insert, not at commit. The stream `fg:outbox` is cut at about 10,000 entries, because the table is the original; the stock stream is never cut by length. Above 80% of
Redis's memory limit, events wait in Postgres.

## Alternatives
- **Compare twice with a pause.** Needs a waiting time that is too short under load or too long otherwise, and still only guesses.
- **Correct single counters while the sale runs.** No pause, but each kind of drift needs its own script, and each could race a buyer.
- **Refill Redis from the Postgres counters.** They are behind by everything that was still in the lost stream. Those units would be sold twice.
- **A separate fence token table.** Another row lock on the hot path for what `stock_epoch` already says.
- **Mark first, publish after.** Loses events instead of repeating them.
- **`outbox.id` as stream id**, so that Redis refuses copies. It also refuses an event that commits late with a smaller id.

## Consequences
- During a rebuild the sale answers `503`. Measured (2026-12-25, 3 runs each, one laptop, provider not counted): 0.08–0.13 s with 100 reservations, 0.39–0.45 s with 1,000,
  1.9–2.0 s with 5,000, 7.4–8.0 s with 20,000. Up to 5 s until the reconciler's next round come on top, and up to 10 s if the provider is silent.
- Every reserve of `redis_lua` reads the sale row once more: **0.55 ms** more per request (median of 500 pairs, old and new code taking turns; 12.38 ms → 12.95 ms). `atomic`,
  which has no such check, differed by 0.05 ms. In bursts of 400 buyers: 2.45 s → 2.53 s, within the spread of the runs.
- The full outbox stream (10,000 events) takes 4.4 MB of Redis's 512 MB.
- A reconciler that is down leaves a lost sale closed. That is safe, but nobody sells.
- Reservations that never got an answer are dropped. The buyer's retry is a new attempt and may find the sale sold out.
- With `appendfsync everysec` Redis can return a second older and sell a unit twice *before* the first check. No repair undoes that, hence `always` (ADR-0002).
- The rebuild needs the idempotency keys. They live 24 h, much longer than a hold, but only while `stream_persister` has not been dead for a day.
- A sale is no longer checked once it has been over for 24 h. If it was still paused then, a person has to look.
- Losing Postgres is not covered. That is a matter of backups and replicas.

Tests: `tests/concurrency/test_epoch_fence.py`, `test_drift.py`, `test_reconcile_postgres.py`; `tests/integration/test_rebuild.py`, `test_polling.py`, `test_outbox.py`,
`test_reconciler_worker.py`; `tests/unit/test_chaos_stack.py`, `test_secrets_in_logs.py`. Scenarios: `make chaos`, results in `docs/phases/phase-7.md`.
