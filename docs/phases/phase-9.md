# Phase 9 — Observability, benchmarks, documentation

Status: **approved 2026-12-26, being built.** Branch `phase-9-benchmarks-docs`.
Source: `docs/plan.md` §11 Phase 9, §12.2, §13; decisions D14, D22, D50, D51, D55. External facts were read in the official docs on 2026-12-26 and are linked where used.

Goal: show what happens during a sale, measure all strategies in a way that others can check, and explain the project in a README in which every number has a source.

## What I found while preparing this
1. **The clock error is not 4%, and it changes.** Over 99 s, compared with the clock of Windows, Python's `monotonic()` was **9.3% short** today. In Phase 8 it was about 4%. The kernel's
   setting `tick` is 9000 instead of 10000, so something slows this clock on purpose; I have not found out what. `CLOCK_MONOTONIC_RAW` agreed with Windows to four digits (ratio 1.0000). → question 5
2. **S2 cannot be "sustained" with 1,000 units.** One container sells 100 to 160 units per second (Phases 6 and 8), so they are gone during the 60 s in which the users arrive. → decision 3
3. **`make up` in a second clone would use your existing containers and database**, because `docker-compose.yml` fixes the project name. → question 9
4. **A burst can pass without testing anything.** If every request fails with `503`, no invariant is violated. → question 7
5. **Two behaviours exist only in the provider that step 91 removes.** Without care they would disappear with it. → step 91
6. A quick search of all 70 commits for the usual key formats (payment gateway, GitHub, AWS, private keys) found nothing. This is not the full scan. Your personal e-mail address is in the commits and
   becomes public with the repo; since the history is not rewritten, it stays there.

## Step 91: payments with a mock gateway only
**Scope decision (owner, 2026-12-26): the project uses the mock payment gateway only. A real provider is out of scope.** This file does not name the removed gateway, so that the final search can be empty.

### What goes
| Where | What |
|---|---|
| `app/services/payments/` | The real gateway's provider and its branch in `factory.py` |
| `app/api/` | `dev.py`, `dev_checkout.html`, their lines in `main.py`, the route in `tests/routes.py` |
| `app/config.py`, `.env.example`, `docker-compose.yml` | Its three keys (api and reconciler), and `PAYMENT_PROVIDER`, which would have one possible value left |
| Reconciler | The gateway's API keys, and `receives_webhooks` in `create_provider`. It exists only to keep the gateway's webhook secret from the reconciler |
| Tests | The provider's own test file and `test_dev_page.py`: 31 tests |
| Tests that only use its name | `test_webhooks.py`, `test_secrets_in_logs.py`, `test_admission.py`, `test_chaos_stack.py`, `conftest.py`: rewritten, not removed |

No migration: no table or constraint names a provider.

### What stays, and where it is tested
| Behaviour | Tests today, all without the removed provider |
|---|---|
| Signed webhooks, wrong signature, repeats | `test_mock_provider.py`, `test_webhooks.py` (integration and concurrency) |
| Late payments, refund marking | `test_webhooks.py`, `test_redis_payments.py`, `test_payment_deadlocks.py` |
| Asking about missing webhooks | `test_polling.py`, one test with the real mock service losing every webhook; chaos C6 |
| The whole journey with failures | `test_journey.py`, chaos C4 |

### What would be lost, and is moved to the mock
1. **A payment without any order is ignored with a `2xx` (D39).** Only the removed provider does this; the mock's client refuses it with `400`. The mock's client gets the same rule, with a test.
2. **An empty webhook secret stops the start.** Otherwise anybody could sign. The check exists only for the removed provider; the mock gets it.
3. **Answers to "was this order paid?"**: payments that are not captured, another order's payment, a broken amount, no JSON, `404`. Tested in detail only there, although the code is shared. The tests move to the mock.
4. **No secret in a log (D59).** That test fails today through the removed provider's settings check. It gets an exception of its own with a secret in a local variable, so it still catches the old bug.

For each of the four I put the bug back once and check that a test fails.

### The docs
- `docs/plan.md`, `CLAUDE.md`, ADR-0004 and the reports of Phases 5 to 8. The manual run in `phase-5.md` goes completely.
- **Design reasons become general:** "a gateway may still capture a payment that failed before", "a gateway may stop sending after repeated refusals". I write *may*, because I cannot claim it for all gateways. The links to the
  gateway's docs disappear, and with them the evidence. The design stays right: it prepares for the worst case.
- **Results and test counts stay as they were,** also where they include removed tests. `phase-5.md` says once that a provider for a real gateway was built then and removed in Phase 9. Without that, old counts would not make sense.
- The commit list in `phase-5.md` goes, the only one that names it. The other lists stay.
- `CLAUDE.md`: D51 becomes exactly "Payments use a mock gateway; a real provider is out of scope." D9, D36 and D41 were only about the manual run: "dropped, see D51". D40, D54 and D59 are reworded. The rules about the real gateway become:
  "No test or script calls a real payment gateway."

### Done when
- The search from your request finds nothing, **also in files that are not committed yet and in file names**; `git grep` alone skips both.
- All tests, lint and types pass; the concurrency suite passes 20 of 20; chaos C4 and C6 pass, three times each.
- The report states the new number of tests, and why it changed.

**What stays visible:** the git history is not rewritten, so old commits still contain the provider, and the message of `1e6d2c1` names it.

## Your eleven questions

### 1. Metrics
| Group | Metrics | Labels |
|---|---|---|
| Requests | duration histogram | route template, method, status class |
| Reservations, payments | counters by result | `result` from a fixed list (`HELD`, `SOLD_OUT`, `CUSTOMER_LIMIT_REACHED`, …) |
| Contention | time spent waiting for the row lock (`pessimistic`), lost attempts and retries (`optimistic`), time in the lease transactions (`redis_lua`) | none |
| Postgres pool | connection-seconds in use, pool size, timeouts | none |
| Workers | time of the last successful round, duration, failures | `job` |
| Backlog | oldest overdue hold, stream events waiting, oldest unpublished outbox row, queue length | none |
| Correctness | units oversold, drift by kind and outcome, orders needing a person | `kind`, `outcome` |
| Sales | available, held, sold | `sale_id`, see below |

**No labels that grow.** Prometheus advises against [labels like user ids](https://prometheus.io/docs/practices/naming/): every new value is a new time series. So:
- Never customer, reservation, order, merchant or request ids, and never the raw URL. An unknown URL counts as `unmatched`, so a scanner cannot create series.
- One exception: three stock gauges with `sale_id`, because the dashboard tells the story of *one* sale. Only live sales and those ended within the last hour, at most 20; older ones disappear. Prometheus keeps 7 days.
- A test sends requests with 200 different customers, unknown URLs and invalid ids. The number of series must not grow, and only labels on a fixed list may exist.

**Pool saturation** is counted as seconds in use, not as "in use right now": a burst lasts 8 s, and a snapshot every few seconds could miss it.

**Scraping:** every API container and every worker serves its own metrics on a **separate port, 9100**, from the
[small server of the client library](https://prometheus.github.io/client_python/exporting/http/). Prometheus asks each container directly every 2 s, never through nginx, which would give the numbers of a random container.
It finds the containers through [Docker's DNS](https://prometheus.io/docs/prometheus/latest/configuration/configuration/#dns_sd_config): the name `api_pool` returns the addresses of all API containers, one or three. A frozen container
shows as down. A killed one disappears from DNS, so alerts also check for *missing* targets.
Numbers about the whole system (backlog, drift, orders) come only from the reconciler; otherwise three containers would report each three times.

**Who can reach it:** only containers in the Compose network. Port 9100 is not published, and nginx does not know it; a test checks that `/metrics` through nginx and on port 8000 gives `404`. This changes
`docs/plan.md` §9, which has `GET /metrics` on the API itself: there, every buyer could read it. Prometheus and Grafana are published on `127.0.0.1` only.

The library's server runs in a thread. This does not break "no workers as threads": it does no work of the system, and it still answers when the event loop is stuck.

### 2. Dashboard
One page, read from top to bottom, for one chosen sale. Provisioned from files; `make observe` starts it.

| Panel | Question it answers |
|---|---|
| 1 Stock: available, held, sold, and a red **oversold** number | What happened to the units? |
| 2 Reserves per second by result | Who got one, who was refused? |
| 3 Response time p50, p95, p99 | What did buyers feel? |
| 4 Postgres pool in use per container, and lock waits | Where is it stuck? |
| 5 Worker lag: last round and backlog per worker | Is everybody keeping up? |
| 6 Drift found and repaired | Do the stores agree? |
| 7 Alerts, with orders needing a person | Does somebody have to act? |

Alerts are Prometheus rules, tested with [`promtool test rules`](https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/):
- oversold > 0 · drift that could not be repaired · pool over 90% for 1 min
- worker without a successful round for 30 s, or missing · stream backlog growing for 1 min
- **orders needing manual review:** any order with `review_reason` (D58)
- **new refunds:** payments that became `REFUND_REQUIRED` in the last 24 h. Only new ones, because nothing marks a refund as done (D4), so an alert on the total would never end.

Alerts are only shown. Nothing sends e-mail; that would need Alertmanager, a further service.

### 3. Benchmarks
| Scenario | Strategies | Runs |
|---|---|---|
| S1: 100 units, 2,000 buyers, 1 container | all six | 18 |
| S2: full journey, 1 container | `atomic`, `pessimistic`, `redis_lua` | 9 |
| S3: S1 on 3 containers behind nginx | `local_lock`, `pessimistic`, `atomic`, `optimistic`, `redis_lua` | 15 |
| S4: 10 units, 5,000 buyers, 1 container | the four correct ones | 12 |
| | | **54** |

**Time (calculated from the speeds of Phases 6 and 8, not measured):** bursts with restarts and warm-ups about 40 min, S2 about 36 min, finding the number of users for S2 about 12 min, checking the client 2 min. So **about 1.5 hours,
2 with repeated runs**. The trial run in step 96 (one round) takes about 45 min and gives the real figure. You need to leave the laptop alone for about 3 hours in total, in two parts.

**Order:** three rounds, each with all strategies in a different order, so that heat or a slow hour does not hit one strategy. One warm-up per start is not counted.
**S2:** Locust, each user reserves, checks out and pays without pausing, with the mock gateway answering at once. A real gateway would add its own time; the results say so; 60 s to arrive, then 120 s measured. Number of users: 5, 10, 15, 25, 50, 100, 200, 400, 800 are tried for 30 s each. The highest at which all three strategies
have a p95 below 1 s for a reserve and fewer than 1% errors is used for all three.

**Busy or sleeping laptop:**
- Before each run: on mains power, and CPU use of Windows and WSL below 10% for 5 s. Otherwise wait, at most 5 min, then stop with a message.
- During each run: a pulse every 100 ms; a gap over 1 s means the machine slept or froze. CPU use *outside* the benchmark's containers and client is recorded, on the Windows side too.
- Before the full run you switch off sleep and close other programs. The script says so and does not change Windows settings.
- It uses its own containers, as chaos does. Prometheus and Grafana are off. An idle dev stack is tolerated only if it passes the CPU check.

### 4. When is a run rejected?
**The rules are committed in step 94, before the first result exists.** Every result file names the version of the rules. Changing a rule later means measuring everything again.

A run is rejected only for what happened to the *machine or the client*:
- not on mains power, or a gap over 1 s in the pulse
- more than 15% of the CPU used by something else, on average during the run
- the clock differs from the Windows clock by more than 0.5%
- the client was the limit: one of its processes over 70% of a core, or the rate over 50% of what the client reaches alone
- the containers do not run the image of the recorded commit

**Version 2 of the rules (approved by the owner, 2026-12-27, before the final measurement):** the Docker engine no longer counts as "something else". It passes on every request between the client and the containers, so it works
more the faster a strategy is; version 1 would have rejected a run *because* it was fast. Its CPU use is measured by itself and stored with every run (`other_cores.docker`). The limit of 15% is unchanged and still covers everything
else on Linux and Windows. If the engine's use cannot be read, it counts as another program, the strict side. It was noticed in the first trial
(2026-12-26), so *after* seeing results: no run was rejected there, but the fastest one on three containers came to 14.1%. That trial finished; I deleted its result file too early, so it is repeated in full, and nothing measured
under version 1 is used. **Memory** of Linux and Windows is recorded with every run too (owner, 2026-12-28). It is no reason to reject a run.

**Never a reason:** slow, an outlier, errors, `502`, a crashed container, or a violated invariant. These are results.

A rejected run is repeated, at most twice per cell; then the cell says "not measured". Rejected runs stay in the file with the reason, and `docs/benchmarks.md` lists them.
**The median is only for speed. For correctness the worst run counts:** one violation in three runs means "violated". All three values are shown; if the fastest is more than 1.5 times the slowest, the cell is marked as unstable.

**An interrupted measurement continues (step 94c).** Every run is on the disk as soon as it is over, also in the search for the number of users and in the check of the client. `--resume FILE` makes again only the
run that was cut off, of which nothing was written. A finished valid run is never repeated, so nobody can pick the better one of two. Rejected runs still count towards the limit of repeats. It refuses a file of another commit, other rules
or other changed files. `docs/benchmarks.md` says when a measurement was interrupted. Tested with a real `SIGKILL` of the runner against a stand-in for the containers; and on 2026-12-27 with the real containers: killed twice, once in the search and once
between two runs. Both times everything finished before was unchanged, no client was left running, and the measurement went on to its end.

### 5. The clock
**Neither correct nor only state: measure with a clock that is right.** All durations of Phase 9 use `CLOCK_MONOTONIC_RAW`, which [is not subject to these adjustments](https://man7.org/linux/man-pages/man2/clock_gettime.2.html).
Each run also compares it with Windows and stores the difference (rule in question 4).
- Rejected: multiplying by a factor. The error was 4% one day and 9% the next.
- Locust uses the wrong clock inside, so our Locust file measures the times itself.
- **The numbers of Phases 6 and 8 stay as they are, with a note, and do not appear in the README.** Comparisons within one session remain valid; times are too short and rates too high.
- Timers inside the containers (a 5 s limit, say) still run up to 10% long. That is stated, not repaired. I would not change the kernel's clock settings: others who run this do not have that fix.

### 6. From a README number to its source
- Each full run writes one file, `benchmark/results/bench-<time>.json`: every run, commit, image id, version of the rules, settings, and machine (CPU, cores, memory, WSL, Docker, power). No host name, no user name.
- It refuses to start with uncommitted changes, so the commit really is what was measured.
- `report.py` writes `docs/benchmarks.md` and the table in the README, between two markers. Below the table: result file, commit, machine. Every row links to its section, which shows all three runs.
- **No benchmark number outside the generated part.** A sentence that needs one points to the table.
- `report.py --check` runs in CI: it generates both again and fails on any difference. It also says if `app/`, `workers/`, `infra/` or `uv.lock` have changed since the measured commit.
- **Please merge with a merge commit, as so far, not with "squash":** otherwise the measured commit is not in `main`.

### 7. CI
A second job starts the real stack and fires 300 buyers at 20 units, for each of the four correct strategies. It fails if:
- an invariant is violated, or one request gets two different final answers
- **not exactly 20 units were given away,** or a request got no final answer. Without this rule, a server that only answers `503` would pass. (`optimistic` may refuse with `409 RESERVATION_CONFLICT`; then fewer than 20 are allowed.)

It prints times and never judges them. Only a hang ends it, through the job's 15 min limit.

**The proof with `naive` stays in CI for good:** the same command runs with `naive` and a delay of 50 ms in its race. This step passes only if the check fails with the exit code for "invariant violated"; "could not start" has another
code and does not count. Today `benchmark.burst` *accepts* an overselling `naive`, so it gets an option `--strict`.
I can prove this locally; on GitHub you see it after your first push.

### 8. D50 and the 35 seconds
The rules are fixed now. Both are decided on the trial run (step 96), **before** the final measurement, because a change would make its numbers worthless.

**D50, lease in Postgres.** Phase 6: 2.30 of 10.10 ms per reserve. New data: the time in the lease transactions in S1 to S3, and the speed of a throwaway version *without* the lease, never committed. That is the most a move could gain.
- **Below 1.5 times the speed in S2 and S3: it stays, and D50 is closed.**
- 1.5 times or more: it still stays in this phase, because the rebuild needs the stored `201` as proof (ADR-0006). The gain goes into the ADR as a reason for a new design.

**35 s in nginx.** It must be longer than the slowest *healthy* answer, or nginx gives up on buyers who are being served. Data: the longest answer without any fault in S1 to S4, plus 2,000 buyers for 2,000 units on three containers.
- New limit = twice that, at least 10 s. **If it comes to 25 s or more, 35 s stays.**
- If lower: the wait for a Postgres connection (30 s today) must go below it too. Then S3, S4 and C3f run again, three times each, with no `502`/`504` without a fault and all invariants kept.
- My expectation: it stays. In Phase 8, 2,000 successful buyers with `atomic` needed about 16 s; twice that is 32 s.

**Result of step 96 (2026-12-27, one round, no run rejected, details in ADR-0009):**
- **D50:** without the lease, `redis_lua` is 1.59 times as fast in S3 and 1.12 times in S2 (10 users). S3 is above the limit, so the lease stays in this phase and the gain is written down as a reason for a new design. Closed.
- **35 s stays.** The slowest healthy answer was 22.5 s (`optimistic`, 2,000 buyers for 2,000 units, three containers). Twice that is 45 s. Nothing in the code changed, so chaos need not run again.
- All four correct strategies kept every invariant. `naive` oversold 1,614 units in S1, `local_lock` 169 on three containers. S2 runs with 25 users in the trial; the final measurement looks for its number again.
- Memory: at least 3,940 MB of Linux and 2,563 MB of Windows stayed free in the trial's 18 runs.
- The first try of the full-sale run crashed because of a mistake in my throwaway script, before any result. It was corrected and run once.

**Result of step 97 (2026-12-27):** 54 of 54 runs valid, none rejected, not interrupted, in 74 minutes instead of the expected two hours. All numbers are in `docs/benchmarks.md`. Memory was lowest on Windows, at 1,388 MB free.
The concurrency suite passed 20 of 20 before it, on the same commit, in four lanes with databases of their own.

**A bug found after it (97a):** nginx wrote the tickets of buyers into its log when it refused a poll (`429`) or got no answer from the API (`502`, `504`). A ticket is the proof of a place in the queue. Phase 8 had switched logging off only
in the poll's own location, but nginx gives these answers from another one. Its test looked before nginx had written the line, so it passed almost always; it failed once here by luck. The new test waits, and fails with the old configuration
for `429` and `502`.
`infra/` is part of what was measured, so **everything is measured again**, although the fix only concerns the log. This was decided before the second result existed. The first file stays in the repo.

**The second measurement (`bench-20261227T230933Z.json`, commit `30641a8`):** 54 of 54 runs valid, none rejected, 74 minutes. At least 3,662 MB of Linux and 1,258 MB of Windows stayed free.
**The same commit in a fresh clone:** 54 valid runs and one rejected; at least 3,067 and 456 MB free. The same strategies were correct and the same ones oversold. The medians were between 0.1% higher and 11.6% lower.

**A second bug, found in these results (97b):** three of the 31 S3 runs did not use three containers. In one of each measurement a single container did all the work (`optimistic` 218.9/s, `pessimistic` 271.8/s), and these count as
valid. In the third, in the clone, nginx reached no container: 2,000 times `502`. It was rejected, but only by luck, for the CPU use of other programs; no rule looks at errors, on purpose.
- **Cause:** while containers are replaced, Docker's DNS now and then answers "server failure". nginx then keeps the old addresses and asks again only after `resolver_timeout`, 30 s by default
  ([source](https://github.com/nginx/nginx/blob/stable-1.30/src/http/modules/ngx_http_upstream_zone_module.c)). Until then healthy containers with new addresses get nothing. Reproduced in 2 of 30 starts, both right after such an answer.
- **Fix:** `resolver_timeout 1s`. A new test makes exactly one lookup fail; it fails with the old configuration.
- **The benchmark** now checks before a run with three containers that nginx reaches all of them, and stops otherwise. This looks at the state before the run and never at a result, so the rules stay at version 2.
- **Older results:** in every run behind D50, the trial and the comparison of Phase 8, the load was even. They stand.

Because `infra/` and the benchmark changed, **everything is measured a third time**, here and in the clone, decided before the third result existed. No single run was taken out or replaced by hand. All files stay in the repo.

**The third measurement, the one in `docs/benchmarks.md` (`bench-20261228T021257Z.json`, commit `ea54096`):** 54 of 54 runs valid, none rejected, not interrupted, 75 minutes. No request without an answer or with a `5xx`, and an even load in all 15 runs with
three containers. At least 3,740 MB of Linux and 438 MB of Windows stayed free; other programs used at most 10.3% of the CPU.
**The same commit in a new clone** (no `.env`, own project name and ports): 54 of 54 valid, none rejected, at least 3,107 and 406 MB free. **Reproduced:** the same strategies are correct, the same ones oversell, and S2 found 25 users again.
The medians differ by at most 6.3% (`naive` in S1); 17 of 18 are within 5%.

**Step 98 was skipped** by the owner's rule (question 8): there was trouble before it.

### 9. Fresh clone
**A new machine runs the README's own commands.** A GitHub workflow, started by hand and on changes to the README, takes a clean virtual machine, reads the quick start *out of the README*, and runs it line by line. If I forget a step
that only works on your laptop, it fails. At the end the burst must be correct.

The full benchmark is not suited to that machine. So on your laptop: a new clone in an empty folder, without `.env`, with its own project name
([`COMPOSE_PROJECT_NAME` overrides the name in the file](https://docs.docker.com/compose/how-tos/project-name/)) and other ports, runs `make up && make bench-all && make report`. That is the plan's "done when", about 2 more hours.
**"Reproduced" means:** the same strategies are correct and the same ones oversell. Speeds may differ; I report by how much.

Not proven: macOS, or Windows without WSL. The README will say so. The best extra test is a friend who follows it without your help.

### 10. Secrets in the git history
Step 92, early, so that a find does not surprise us at the end. [gitleaks](https://github.com/gitleaks/gitleaks) scans every commit of every branch, with hidden values in its output. It gets security fixes only by now, which is enough for this.
- A second script checks whether any secret value in your `.env` occurs anywhere in the history. It prints only the variable's name and yes or no.
- It also covers PR texts and the logs of CI, which become public too, and the result files.
- To prove that the scan works, it must find a fake key in a throwaway repository.
- **If it finds something real, I stop.** First you replace the key at the provider; a replaced key is worthless, so it may stay in the history, which is not rewritten.
- Repeated right before you make the repo public. After that, switch on GitHub's secret scanning with push protection.

### 11. Image on GitHub Container Registry (optional)
A job on `main` only, after all checks have passed. It publishes `ghcr.io/<owner>/<repo>` with the commit id and `latest` as tags, using the workflow's own token, with write access to packages for this job only. No new secret.
A new package is [private at first](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry); you make it public, and [that cannot be undone](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility). It can only be proven after the merge.
**It is dropped first if anything takes longer.** Nothing depends on it; the README builds the image locally.

## Steps
| Step | Content | Proof |
|---|---|---|
| 91 | **Mock gateway only:** remove the real provider, the dev page and every mention | See above |
| 92 | Secret scan of the whole history, PR texts and CI logs | Finds a planted key; report without values |
| 93 | Metrics in the API and all workers on port 9100; Prometheus, Grafana, alerts, `make observe` | Label test, `404` from outside, `promtool` tests, cost per reserve compared with before; a real sale on the dashboard, with an image for the README |
| 94 | Benchmark tools: right clock, S1 to S4, Locust, **rules for rejection** | Each rule rejects a run made to break it; an oversold run is never rejected |
| 95 | `report.py`, `--check`, CI burst with the `naive` proof | A changed number fails; `naive` fails with the right code |
| 96 | Trial run; decide D50 and the 35 s; ADR-0009 | The rules of question 8, applied |
| 97 | **Final measurement**, code frozen; `docs/benchmarks.md`; `docs/architecture.md` | 54 valid runs, or "not measured" |
| 98 | *Optional:* image on GitHub Container Registry | After the merge |
| 99 | **README, last.** Fresh clone on GitHub and on this laptop | Question 9 |

No step and no benchmark waits for a manual payment run. The README says plainly, near the top: **"Payments run against a mock gateway. No real payment provider is connected."**

## Decisions for you
**Answered 2026-12-26:** yes to the recommendations on 1 to 6. Licence: MIT. Step 98: yes, but skipped if anything before it had trouble.

1. **Commits.** The exception for Phase 8 is over. The same rules here, with messages `91 - …` to `99 - …` and fixes `91a - …`? Otherwise I stop after every step and you commit; the measurements need a commit.
2. **New packages and images,** all in the plan's stack except gitleaks: `prometheus-client`; `locust` (development only; it brings about 15 packages, among them Flask and gevent); images of Prometheus 3.17, Grafana 13.4 and gitleaks 8.30 (run once, not part of the stack).
3. **S2 with 20,000 units instead of 1,000,** so that it does not sell out while we measure. I recommend it; it changes `docs/plan.md` §12.2. With 1,000 it would be a second burst.
4. **`/metrics` on its own port** instead of on the API, and `sale_id` as the one exception among the labels. I recommend both.
5. **`public_key` in the provider interface,** and the field `provider_key` in the answer to a checkout. Both exist only for the removed browser page and would always be empty. You said to keep the interface; I recommend
   keeping its name and its three methods (create an order, ask about payments, read a webhook) and removing this one property.
6. **`ENVIRONMENT=prod`** refuses the mock, because its secret is public. Without a real provider the API can then not start in `prod` at all. I recommend keeping this: a shop that takes no real money should not call itself production.
7. **Licence.** There is none, so others may read the code but not use it. MIT is usual for a portfolio project. Your choice; I add the file in step 99.
8. **Step 98**, the image: yes or no? I recommend deciding after step 97.

## Risks
| Risk | Answer |
|---|---|
| The metrics slow down what they measure | Cost measured in step 93, alternating with the version before, and reported |
| Client, Postgres and containers share one laptop with 7 GB for WSL | Stated beside the table. Memory and killed containers are recorded; 5,000 connections are tried in step 94 |
| `redis_lua` is not the fastest | Then the README says so, and why. In Phase 6 it was slower than `atomic` when most buyers were refused |
| Too many runs are rejected | The rules stay. We find a quieter time, or the cell says "not measured" |
| `naive` does not oversell in some CI run | 50 ms delay, 300 buyers at once; the step runs 20 times locally before it is committed |

## Done when
- All tests, lint and types pass; the concurrency suite passes 20 of 20; chaos passes again if step 96 changed anything.
- Step 91 is complete, and its search still finds nothing at the very end.
- 54 valid runs or an honest gap; `report.py --check` is green.
- The README's commands work on a clean machine; the clone on this laptop reaches the same verdicts.
- No secret in the history. D50 and the 35 s are closed, with numbers.

## Not in this phase
Alerts by e-mail · Alertmanager · tracing · measurements on several machines · deployment, waitlist, merchant webhooks (11.10) · a real payment provider · making the repo public (you do that)

## What you should be able to explain
1. Why a customer id as a label would bring Prometheus down, and why `sale_id` is acceptable here.
2. Why the rules for rejection had to exist before the numbers.
3. Why the median is right for speed and wrong for correctness.
4. Why a check that has never failed proves nothing, and how `naive` proves this one.
5. Why latency in a burst mostly measures the queue, and which scenario shows what a buyer feels.
