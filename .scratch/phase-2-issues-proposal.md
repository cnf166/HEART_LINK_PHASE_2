# Proposed Phase 2 GitHub Issues

Repository: `cnf166/HEART_LINK_PHASE_2`  
Target branch: `main-phase-2`  
Source: approved `docs/phase-2-technical-spec.md`  
Status: approved and published as GitHub Issues #2–#18.

Existing issue search found no existing issues matching this Phase 2 backlog. GitHub issue #1 is a closed pull request; the repository metadata confirms `main-phase-2` is the default branch.

## Workstream A — Benchmark foundation

### 1. [QA] Pin Kaggle benchmark runs to Heartlink repository commits

**Proposed triage label:** `ready-for-agent`

#### Context

The Kaggle notebook is the approved Phase 2 baseline, but its repository default points to a different project and its default branch is unpinned.

#### Problem

Results cannot be reliably attributed to this repository or compared across baseline and candidate commits.

#### Proposed solution

Correct the benchmark configuration so a run explicitly identifies `cnf166/HEART_LINK_PHASE_2` and checks out a full commit ref. Record the resolved full SHA in each result bundle.

#### Scope

- Keep the existing S1–S7 workload definitions and current benchmark settings intact.
- Support separate pinned runs for Phase 1 reference `b7fd0cb`, current baseline `6703b4fe7c33d319a0eb9154033e9719d3e48974`, and candidate commits.
- Include repository, requested ref, resolved SHA, and notebook revision in environment metadata.

#### Out of scope

- Changing S1–S7 workload parameters or acceptance targets.
- Running the baseline experiments.
- Adding benchmark dependencies or infrastructure.

#### Implementation hints

Use the notebook's existing repository/ref configuration. Fail clearly if a ref cannot be resolved or the checked-out SHA differs from the requested commit. Do not use a moving branch as a candidate identifier.

#### Acceptance criteria

- [ ] A run checks out the requested commit from `cnf166/HEART_LINK_PHASE_2`.
- [ ] Results record the requested ref and resolved full commit SHA.
- [ ] The baseline refs `b7fd0cb` and `6703b4fe7c33d319a0eb9154033e9719d3e48974` can each be selected explicitly.
- [ ] Existing S1–S7 workload definitions and parameters are unchanged.

#### Testing requirements

- [ ] Validate checkout behavior for both baseline refs and a candidate ref.
- [ ] Verify the recorded SHA matches `git rev-parse HEAD` in each run.
- [ ] Compare notebook workload configuration before and after to confirm S1–S7 are unchanged.

#### Dependencies

None.

### 2. [Experiment] Reproduce pinned S1–S7 benchmark controls

**Proposed triage label:** `ready-for-agent`

#### Context

The approved spec requires baseline controls at `b7fd0cb` and the current baseline before candidate comparisons.

#### Problem

Phase 1 results are environment-specific and do not establish the current Kaggle control range or whether current behavior still matches the report.

#### Proposed solution

Run the unchanged S1–S7 controls three independent times for each pinned commit on the fixed Kaggle environment. Report median and range and preserve raw output.

#### Scope

- Run at 4 vCPU / 32 GB with the application, PostgreSQL, and load generator colocated.
- Keep database/JVM settings, data seed, warmup, duration, and workload parameters fixed across refs.
- Record CPU and memory saturation, JVM/PostgreSQL resources, errors, latency percentiles, and correctness results.
- Rerun any metric whose median is within 5% of a threshold, whose range crosses a threshold, or that is otherwise high variance.

#### Out of scope

- Candidate code changes or tuning.
- Replacing benchmark workloads or interpreting synthetic results as production SLAs.

#### Implementation hints

Use the pinned-run support from Issue 1. Keep each run independent and retain separate run IDs and raw CSV/results. Any environment drift invalidates that comparison and should be recorded.

#### Acceptance criteria

- [ ] Three independent S1–S7 control runs are completed for each pinned baseline commit.
- [ ] Median and range are reported for each performance metric.
- [ ] Every correctness audit passes in every run; any failure is called out and blocks use of that baseline as a valid control.
- [ ] Commit SHA, notebook revision, workload settings, seed, and environment metadata accompany the results.
- [ ] Borderline/high-variance results have additional runs and are reported separately.

#### Testing requirements

- [ ] Verify all benchmark correctness assertions and database audits after every run.
- [ ] Confirm raw results can be traced to their commit and run metadata.
- [ ] No application code tests are required for this measurement-only task.

#### Dependencies

- Blocked by Issue 1: pinned benchmark runs.

### 3. [QA] Add configurable chat traffic to the S6 mixed workload

**Proposed triage label:** `ready-for-agent`

#### Context

S6 is the existing mixed-session baseline, while chat is currently measured in separate S7 scenarios. The accepted spec requires chat reads and sends in mixed load.

#### Problem

Current mixed-load results cannot show whether swipe/recommendation traffic starves chat or whether chat traffic affects other endpoints.

#### Proposed solution

Extend S6 with parameterized chat reads and sends while retaining the original S6 control unchanged. Allow workload shares to be configured and recorded so sensitivity runs can assess uncertain traffic mixes without asserting one is production traffic.

#### Scope

- Add chat reads and sends using authorized test users and active matches.
- Support configurable read/send shares and record those values in run metadata.
- Collect per-operation request count, RPS, p50/p95/p99, errors, and timeouts.
- Preserve an unchanged S6 control run alongside chat-mixed runs.

#### Out of scope

- Selecting a production traffic mix or changing production chat behavior.
- Changing pool sizes or adding a delivery mechanism.

#### Implementation hints

Reuse existing S7 data setup and request helpers where suitable. Keep the new traffic shares explicit benchmark parameters; do not hard-code them as product assumptions.

#### Acceptance criteria

- [ ] The original S6 scenario remains available with its existing behavior and parameters.
- [ ] A separate S6 variant includes chat reads and sends at configurable shares.
- [ ] Per-workload metrics distinguish chat reads, chat sends, swipes, and recommendation reads.
- [ ] Configured traffic shares and the fixed hardware envelope appear in result metadata.
- [ ] The mixed chat scenario can exercise both an isolated chat comparison and mixed-load fairness measurement.

#### Testing requirements

- [ ] Validate request generation against active-match authorization and existing message constraints.
- [ ] Verify generated operations and configured shares match the recorded scenario metadata.
- [ ] Run a short harness sanity pass; do not change the full benchmark control parameters.

#### Dependencies

- Blocked by Issue 1: pinned benchmark runs.

## Workstream B — Recommendation query and pagination

### 4. [Experiment] Diagnose recommendation query cost and test keyset candidate if needed

**Proposed triage label:** `ready-for-agent`

#### Context

Recommendations currently exclude outgoing swipes with an ordered anti-join and restart from the lowest user ID. The existing `(swiper_id, target_id)` unique index may support the probe. The working target at 20,000 outgoing swipes is API p95 ≤35 ms, SQL ≤7.5 ms, and ≥340 RPS at 8 clients.

#### Problem

Phase 1 measured 14.69 ms SQL time and 170 RPS at 20,000 swipes. The actual query plan and index effectiveness must be confirmed before selecting a new design.

#### Proposed solution

Capture `EXPLAIN (ANALYZE, BUFFERS)` and request metrics first. If the query misses target, compare a keyset-pagination prototype on the same data. Do not build a maintained queue in this task.

#### Scope

- Exercise histories H=0/100/1,000/5,000/10,000/20,000 with the 50,000-user fixture.
- Record API p50/p95/p99, RPS, SQL time, shared blocks, database CPU/request, and query plan.
- If target is missed, prototype and benchmark keyset continuation, including sparse eligible rows, exhausted results, incoming likes, and concurrent swipe writes.
- Preserve the current user exclusion, outgoing swipe exclusion, incoming-like eligibility, and deterministic ID order.

#### Out of scope

- Production implementation or migration.
- A maintained candidate queue or additional infrastructure.
- Changing recommendation ranking or product behavior.

#### Implementation hints

Use the pinned benchmark and existing PostgreSQL index. Keep any keyset prototype isolated from production code and disclose cursor assumptions and write costs.

#### Acceptance criteria

- [ ] The current plan and index use are documented at each required history size.
- [ ] Current-query results are compared with the agreed 20k and H=0 targets.
- [ ] If the current query meets target, the report records that keyset work is not justified by this benchmark.
- [ ] If it misses target, keyset results include cursor progression, no skipped/re-served eligible profiles, and performance measurements.
- [ ] A recommendation is made from measurements; no queue is proposed unless both query optimization and keyset fail target.

#### Testing requirements

- [ ] Verify self/outgoing exclusions and incoming-like eligibility at every query variant.
- [ ] Verify deterministic continuation and exhausted-page behavior for any keyset prototype.
- [ ] Re-run correctness checks under concurrent swipes.
- [ ] Run three independent measurements and apply the agreed borderline rule.

#### Dependencies

- Blocked by Issue 2: reproducible pinned controls.

### 5. [Performance] Implement the measured recommendation optimization

**Proposed triage label:** `needs-triage` — not ready until Issue 4 identifies a target-missing bottleneck and selects a measured approach.

#### Context

Issue 4 will determine whether the current query meets target and, if not, which bounded optimization improves it.

#### Problem

The implementation cannot be specified responsibly until query-plan and candidate results are available.

#### Proposed solution

Implement only the recommendation change selected by Issue 4. If the baseline already meets its thresholds, close this task as not planned with the benchmark evidence and make no production change.

#### Scope

- Apply the selected query/index or keyset approach to the recommendation path.
- Preserve all recommendation semantics and ensure any cursor is scoped to the authenticated user.
- Add or update API contract documentation if pagination changes.
- Attach before/after benchmark results.

#### Out of scope

- A maintained candidate queue unless Issue 4 shows simpler options fail and a follow-on approval selects it.
- Changing recommendation ranking or adding infrastructure.

#### Implementation hints

Use only the winning approach documented in Issue 4. Keep schema changes additive and justify each index against read and write measurements.

#### Acceptance criteria

- [ ] The implemented change matches the approach selected by Issue 4.
- [ ] Recommendation exclusions, incoming-like eligibility, deterministic order, and pagination correctness remain intact.
- [ ] The 20k and H=0 acceptance targets pass under the fixed benchmark protocol.
- [ ] The candidate improves over the pinned current baseline without violating Phase 1 behavior.
- [ ] Any hard-to-reverse choice is recorded with the experiment evidence.

#### Testing requirements

- [ ] PostgreSQL-backed API/service tests cover exclusions, cursor ownership/continuation where relevant, and concurrent swipe effects.
- [ ] Query-plan and benchmark comparisons meet Section 3 targets in three runs with zero correctness failures.

#### Dependencies

- Blocked by Issue 4: measured recommendation approach.

## Workstream C — Swipe serialization and concurrency

### 6. [Experiment] Compare current swipe locks with pair advisory locking

**Proposed triage label:** `ready-for-agent`

#### Context

`SwipeService` currently locks both user rows in ascending ID order. Hot traffic serializes unrelated pairs sharing a user. The working Zipf 1.2 target is ≥1,235 RPS at 32 clients, hot-target p95 ≤45 ms, and ≤5% throughput loss versus uniform traffic.

#### Problem

The current synthetic Zipf workload lost about 14% throughput. Removing row locks without equivalent pair coordination can lose a match when reciprocal likes race.

#### Proposed solution

Prototype a PostgreSQL transaction-scoped advisory lock based on the canonical unordered user pair, then compare it against current row locks. Keep production behavior unchanged during the experiment.

#### Scope

- Use the same seed, concurrency sweep, uniform/Zipf 1.2 workloads, and host for both variants.
- Test high-contention popular targets, simultaneous reciprocal likes, duplicate requests, and rollback on match/notification failures.
- Report RPS, hot/cold p50/p95/p99, lock waits, deadlocks/retries, errors, and CPU.
- Audit swipe, match, and notification invariants after each run.

#### Out of scope

- Shipping the advisory lock or replacing current production locking.
- Adding a lock table unless the advisory approach fails a stated requirement.
- Changing match or notification business rules.

#### Implementation hints

Use a deterministic canonical pair key. If hashed, a collision may over-serialize pairs but must never fail to coordinate the same pair. Keep match and notification writes in the existing swipe transaction.

#### Acceptance criteria

- [ ] Both lock variants are measured under identical controls.
- [ ] Advisory locking results meet or fail the accepted swipe targets with all metrics reported.
- [ ] Every correctness audit passes: one directed swipe, one canonical match, two notifications, atomic rollback, and no missed reciprocal match.
- [ ] No deadlock occurs in any correctness or target run.
- [ ] A recommendation states whether the measured gain warrants production adoption.

#### Testing requirements

- [ ] PostgreSQL concurrency tests race many reciprocal and duplicate pairs for both variants.
- [ ] Inject failures into match/notification persistence and verify complete rollback.
- [ ] Run three independent benchmark trials and apply the agreed borderline rule.

#### Dependencies

- Blocked by Issue 2: reproducible pinned controls.

### 7. [Performance] Implement the measured swipe serialization strategy

**Proposed triage label:** `needs-triage` — not ready until Issue 6 selects a winning strategy and confirms a target gap.

#### Context

Issue 6 will compare the current lock path and pair advisory locking while checking match correctness.

#### Problem

The implementation strategy depends on measured contention and advisory-lock correctness.

#### Proposed solution

Adopt only the measured strategy selected by Issue 6. If the current row-lock approach meets target or the candidate fails correctness, close as not planned and retain current behavior.

#### Scope

- Implement the selected swipe serialization approach.
- Keep swipe, canonical match, and both notifications atomic.
- Preserve duplicate-swipe response and failure rollback behavior unless an approved contract explicitly changes it.
- Document and test lock ordering/key generation.

#### Out of scope

- Lock tables, external lock services, or infrastructure not selected by Issue 6.
- Idempotency semantics (tracked separately).

#### Implementation hints

Use the exact measured approach and key scheme from Issue 6; do not generalize to multi-instance deployment requirements beyond the agreed PostgreSQL single-instance target.

#### Acceptance criteria

- [ ] The production lock path matches the approach chosen by Issue 6.
- [ ] All Phase 1 swipe/match/notification invariants pass under PostgreSQL concurrency tests.
- [ ] Zipf and uniform targets pass without deadlocks or correctness violations.
- [ ] The implementation meets the applicable swipe targets and outperforms its pinned baseline.
- [ ] Rollback to the previous lock strategy is documented.

#### Testing requirements

- [ ] Run existing and extended PostgreSQL concurrency tests, including simultaneous mutual likes and injected failures.
- [ ] Run three Kaggle benchmark repetitions and preserve median/range and raw outputs.

#### Dependencies

- Blocked by Issue 6: measured lock strategy.

## Workstream D — Pool fairness and mixed workloads

### 8. [Experiment] Measure shared-pool fairness under mixed load

**Proposed triage label:** `ready-for-agent`

#### Context

The application shares one Hikari datasource. Phase 1 documented a default pool of 10 and 200 Tomcat threads, but did not isolate pool waits from CPU saturation.

#### Problem

Swipe lock waits may occupy connections and increase chat/read latency. Increasing pool size could move contention into PostgreSQL rather than fix it.

#### Proposed solution

Run the current pool first with the chat-extended S6 workload. Tune pool size only if measurements show acquisition wait contributes to a missed target; change one variable per candidate.

#### Scope

- Compare isolated and mixed p95 for recommendations, swipes, chat reads/sends, matches, and notifications.
- Capture Hikari active/idle/pending connections and acquisition times, PostgreSQL sessions/lock waits/CPU, JVM CPU, errors/timeouts, and burst recovery.
- Keep the fixed Kaggle resource envelope and all other benchmark settings constant.

#### Out of scope

- Production pool changes, multiple pools, bulkheads, or datasource separation.
- Changing application or database resources.

#### Implementation hints

Use Issue 3's configurable S6 chat traffic. First run the present pool configuration. Candidate settings are experiment-only and should be tested one at a time after identifying pool pressure.

#### Acceptance criteria

- [ ] The current pool's acquisition p95 and per-workload p95 are reported under isolated and mixed load.
- [ ] The 20% cross-workload p95 increase, 50 ms acquisition p95, and <0.1% errors/timeouts criteria are evaluated.
- [ ] CPU and memory saturation are reported so pool pressure is not inferred from throughput alone.
- [ ] Pool-size candidates are tested only if acquisition waits materially contribute to a target miss.
- [ ] The report recommends retain/tune or identifies a separate experiment needed; no production setting changes are made here.

#### Testing requirements

- [ ] Validate workload proportions and per-endpoint metrics.
- [ ] Exercise overload bursts and verify service recovery.
- [ ] Run three independent measurements per compared setting; apply borderline rule.

#### Dependencies

- Blocked by Issue 2: baseline controls.
- Blocked by Issue 3: chat-enabled S6 harness.

### 9. [Performance] Apply the measured connection-pool or admission-control change

**Proposed triage label:** `needs-triage` — not ready until Issue 8 identifies a bottleneck and a winning, bounded change.

#### Context

Issue 8 will determine whether pool acquisition is a material source of mixed-load regression.

#### Problem

Changing the pool or adding admission control without evidence may move the bottleneck into PostgreSQL or add needless complexity.

#### Proposed solution

Apply only the single configuration or admission-control change selected by Issue 8. If the current shared pool meets target, close as not planned.

#### Scope

- Apply the selected setting or bounded admission behavior.
- Define timeout/overload responses if the selected approach adds backpressure.
- Preserve transaction boundaries and database connection budget.

#### Out of scope

- Multiple pools or database instances unless separately approved after evidence.
- Any change to swipe/match transaction atomicity.

#### Implementation hints

Prefer the smallest measured configuration change. If any isolation boundary is selected, verify total connections and retain one transaction manager for atomic business writes.

#### Acceptance criteria

- [ ] The change matches Issue 8's measured recommendation.
- [ ] Mixed-load targets pass and no endpoint regresses beyond its agreed budget.
- [ ] Saturation produces bounded, documented behavior and recovery after bursts.
- [ ] The change can be reverted to the measured baseline settings.

#### Testing requirements

- [ ] Configuration/integration tests cover limits and timeout behavior if changed.
- [ ] Run mixed workload at the same concurrency and hardware as the baseline, with three repetitions.

#### Dependencies

- Blocked by Issue 8: measured pool or admission-control choice.

## Workstream E — Chat delivery and read efficiency

### 10. [Experiment] Compare chat polling, cursor polling, and existing SSE

**Proposed triage label:** `ready-for-agent`

#### Context

Current polling repeatedly reads recent messages when chats are idle. Existing SSE emitters are in-memory and best-effort; chat has no push or reconnect cursor.

#### Problem

At 1,000 pollers and two-second intervals, Phase 1 produced about 499 reads/s. The current benchmark does not establish the cost and recovery behavior of the approved alternatives under mixed load.

#### Proposed solution

Compare current polling, cursor-based polling, and a chat SSE prototype that treats events as hints and retrieves durable messages from PostgreSQL after reconnect. Keep all prototypes out of production until selected.

#### Scope

- Compare isolated and chat-enabled mixed workloads at the approved history sizes and 200/1,000 two-second pollers.
- Measure request/DB reads per second, rows/bytes, DB/JVM CPU, pool wait, message visibility p95, open connections/memory, reconnect recovery, and missed/duplicate visible messages.
- Preserve authorization, active-match checks, match cancellation semantics, and stable message IDs.

#### Out of scope

- Adding a broker or multi-instance coordination.
- Production delivery-path changes.
- New chat product features.

#### Implementation hints

For SSE, commit the message before emitting an event and use database catch-up after reconnect. Use message IDs for deduplication; do not treat event delivery as the durable source of truth.

#### Acceptance criteria

- [ ] Results compare all three options using the same hardware and message fixtures.
- [ ] The 2-second message visibility p95 and ≤100 idle DB reads/s per 1,000 chats targets are evaluated.
- [ ] Reconnect tests recover all committed messages without duplicate client-visible messages.
- [ ] Mixed-load results quantify impact on recommendations and swipes.
- [ ] The report recommends an option only when it meets target and preserves reconnect correctness; otherwise it records the unmet requirement.

#### Testing requirements

- [ ] PostgreSQL-backed tests verify authorization and no sends after completed unmatch.
- [ ] Disconnect/reconnect and duplicate-event tests audit message IDs and durable history.
- [ ] Run three independent trials per option and apply the borderline rule.

#### Dependencies

- Blocked by Issue 3: chat-enabled mixed workload harness.

### 11. [Performance] Implement the measured chat delivery/read strategy

**Proposed triage label:** `needs-triage` — not ready until Issue 10 selects an option from measured results.

#### Context

Issue 10 will measure current polling, cursor polling, and existing SSE under isolated and mixed load.

#### Problem

The final delivery path and cursor contract are intentionally unselected until their read cost, visibility, and recovery behavior are measured.

#### Proposed solution

Implement the option selected by Issue 10. If current polling meets targets, retain it and close this task as not planned.

#### Scope

- Implement the selected client-visible discovery behavior and any required cursor contract.
- Use PostgreSQL message rows as durable truth and recover from reconnects without missed or duplicate messages.
- Preserve existing authorization and unmatch rules.

#### Out of scope

- Multi-instance event fanout, broker adoption, or other infrastructure.
- Read receipts, media, editing, or deletion features.

#### Implementation hints

Follow the design and event/cursor contract selected in Issue 10. Keep current history pagination available as the recovery path.

#### Acceptance criteria

- [ ] Behavior matches the measured option selected in Issue 10.
- [ ] The chat responsiveness and idle-read targets pass on the fixed benchmark environment.
- [ ] Reconnect returns every committed message once by stable message ID.
- [ ] Existing membership and cancellation behavior remains unchanged.
- [ ] Rollback to existing polling is documented and viable.

#### Testing requirements

- [ ] PostgreSQL-backed API tests cover message retrieval, authorization, and unmatch races.
- [ ] SSE/cursor reconnect tests cover lost and duplicate notifications/events.
- [ ] Run three isolated and mixed-load benchmark repetitions.

#### Dependencies

- Blocked by Issue 10: measured chat delivery/read choice.

## Workstream F — Retry safety and idempotency

### 12. [Experiment] Validate idempotency persistence and replay contract

**Proposed triage label:** `ready-for-agent`

#### Context

The accepted contract covers swipe and chat: keys are scoped by authenticated user and operation, retained for 24 hours, identical payloads replay the original result, and changed payloads conflict. The persistence mechanism and exact response representation remain open.

#### Problem

Swipe uniqueness prevents duplicate swipe rows but does not replay the original response. Chat retries can create duplicate messages. A persistence choice must be safe under concurrent requests and transaction failures.

#### Proposed solution

Compare PostgreSQL-backed idempotency representations using fault injection and concurrency tests. Recommend a minimal representation that atomically commits with each business effect, and document key fingerprinting, replay response, expiration, and cleanup behavior.

#### Scope

- Evaluate same-key/same-payload retries, changed payload conflict, concurrent duplicate keys, cross-user isolation, 24-hour retention, expiry, and reciprocal-swipe timing.
- Measure added latency, table/index growth, pool usage, and cleanup cost for any prototype.
- Keep prototypes isolated; do not add a production migration in this experiment.

#### Out of scope

- Implementing swipe or chat idempotency in production.
- Adding Redis or any unapproved infrastructure.
- Extending the 24-hour retention window.

#### Implementation hints

PostgreSQL is the approved persistence boundary. Keep the idempotency record and business effect in one transaction. Ensure a same key with a different canonical payload cannot alias.

#### Acceptance criteria

- [ ] A recommended persistence and replay model is documented with alternatives and measured trade-offs.
- [ ] Same-key retries converge to exactly one business effect in the prototype.
- [ ] Different payloads under a key conflict; one user's key cannot expose another user's result.
- [ ] Expiry and cleanup cannot invalidate the 24-hour retry contract.
- [ ] Added latency, storage/index growth, pool usage, and cleanup cost are reported.

#### Testing requirements

- [ ] PostgreSQL fault-injection tests commit the business row, drop the response, and retry.
- [ ] Race duplicate keys, changed payloads, cross-user reuse, expiry, and reciprocal likes.
- [ ] Run three independent performance measurements for any prototype and apply the borderline rule.

#### Dependencies

None. Run after baseline controls when cost comparisons are needed.

### 13. [Core] Make swipe retries replay their original result

**Proposed triage label:** `needs-triage` — not ready until Issue 12 selects the persistence/replay representation.

#### Context

The accepted 24-hour idempotency contract applies to swipe. A committed swipe retry currently may return `409 ALREADY_SWIPED` instead of the original result.

#### Problem

A client that loses the response cannot safely determine whether the first swipe committed, especially when it also created a match and notifications.

#### Proposed solution

Implement the swipe portion of the idempotency model selected by Issue 12, atomically with swipe, match, and notification effects.

#### Scope

- Scope keys to the authenticated user and swipe operation.
- Replay the original result for the same key and payload for 24 hours.
- Return a conflict for a changed payload under the same key.
- Preserve canonical match creation and both notifications.

#### Out of scope

- Chat idempotency (Issue 14).
- Changing ordinary duplicate-swipe semantics without a key.
- Rate limiting.

#### Implementation hints

Use only the PostgreSQL representation selected by Issue 12. Store the response/outcome consistently with transaction commit; avoid replaying another user's result.

#### Acceptance criteria

- [ ] Same-key/same-payload retries within 24 hours create no duplicate effect and return the original response.
- [ ] Same key with a different target or action conflicts.
- [ ] Simultaneous same-key requests converge to one swipe, at most one match, and exactly two match notifications where applicable.
- [ ] A failed transaction leaves neither a committed idempotency result nor partial business effects.
- [ ] Key expiry and cleanup preserve the documented retention window.

#### Testing requirements

- [ ] PostgreSQL integration tests cover lost response, concurrent retries, conflict, expiry, cross-user key isolation, and reciprocal likes.
- [ ] Benchmark keyed swipe latency/RPS and storage cost against the pinned unkeyed control.
- [ ] Existing swipe/match rollback and concurrency tests pass.

#### Dependencies

- Blocked by Issue 12: selected idempotency persistence model.

### 14. [Core] Make chat retries replay their original result

**Proposed triage label:** `needs-triage` — not ready until Issue 12 selects the persistence/replay representation.

#### Context

The accepted 24-hour idempotency contract applies to chat sends. Repeating a chat POST currently may create another message.

#### Problem

Transient network failure can produce duplicate visible messages even though the client intended one send.

#### Proposed solution

Implement the chat portion of the persistence/replay model selected by Issue 12, preserving the match authorization and cancellation transaction behavior.

#### Scope

- Scope keys to the authenticated user and chat-send operation.
- Replay the original message result for the same key/payload for 24 hours.
- Conflict on changed payload under the same key.
- Commit the message and idempotency result atomically.

#### Out of scope

- Swipe idempotency (Issue 13).
- New message editing, deletion, or read state.
- Changing chat delivery transport.

#### Implementation hints

Use the selected PostgreSQL persistence model from Issue 12. The idempotency record must not bypass active-match membership or cancellation checks.

#### Acceptance criteria

- [ ] Same-key/same-payload retries create one message and replay its original response for 24 hours.
- [ ] Same key with different content or match conflicts.
- [ ] A failed transaction leaves no message or successful replay record.
- [ ] A retry cannot send after an unmatch that has already completed.
- [ ] Key expiry and cleanup preserve the 24-hour contract.

#### Testing requirements

- [ ] PostgreSQL integration tests cover lost response, concurrent duplicate sends, changed payload, cross-user isolation, expiry, and unmatch races.
- [ ] Benchmark keyed chat send latency/RPS and storage cost against the unkeyed control.
- [ ] Existing chat authorization and cancellation tests pass.

#### Dependencies

- Blocked by Issue 12: selected idempotency persistence model.

## Workstream G — Abuse evidence and rate limits

### 15. [Experiment] Establish legitimate and abusive request-rate evidence

**Proposed triage label:** `needs-info` — quota decisions require legitimate-use data that is not in the repository.

#### Context

The spec defers rate-limit quotas until legitimate per-user p99 rates and burst behavior are measured. No such production distribution is documented in the repository.

#### Problem

Choosing quotas from synthetic Kaggle request rates could reject legitimate users or fail to constrain abuse.

#### Proposed solution

Identify an approved source of privacy-safe per-user endpoint-rate and burst distributions. If suitable traces are unavailable, record the data gap and keep quota selection blocked; do not invent values.

#### Scope

- Define the minimum data needed for swipe and message rates, burst durations, account/IP grouping, and normal versus abusive classifications.
- Analyze only approved, privacy-safe aggregates or explicitly labeled synthetic sensitivity profiles.
- Recommend whether the evidence supports a limiter and the quota ranges to review with the product owner.

#### Out of scope

- Collecting identifiable user content or adding telemetry without approval.
- Selecting final quotas or implementing a limiter.
- Treating synthetic Kaggle load as legitimate-user evidence.

#### Implementation hints

Use aggregate counts and percentiles; avoid message content and direct identifiers. Keep account-level and IP-level conclusions separate because shared IPs can represent multiple users.

#### Acceptance criteria

- [ ] A data source and privacy-safe analysis method are documented, or the absence of a suitable source is explicitly recorded.
- [ ] Legitimate per-user p99 rates and burst distributions are reported separately for swipe and message operations when data exists.
- [ ] Abuse evidence and normal-use evidence are distinguished; no quota is inferred from synthetic load alone.
- [ ] If evidence is absent, the issue records the owner/input needed and leaves limiter implementation blocked.

#### Testing requirements

- [ ] Validate aggregate calculations against source totals and remove personally identifying fields from artifacts.
- [ ] If only synthetic profiles are available, test that outputs are clearly labeled synthetic and are not reported as product quotas.

#### Dependencies

None. Requires an authorized traffic-data source from the repository owner/product team.

### 16. [Performance] Implement an evidence-based rate limiter

**Proposed triage label:** `needs-info` — not ready until Issue 15 provides legitimate traffic evidence and the owner approves endpoint scope and quotas.

#### Context

The service has no limiter, but the approved spec explicitly defers implementation until an abuse gap and legitimate-use envelope are demonstrated.

#### Problem

Without agreed quotas, an implementation would either guess user limits or add a counter mechanism whose contention may worsen database performance.

#### Proposed solution

After Issue 15 and owner approval, implement the smallest limiter design that fits the confirmed single-instance deployment and approved endpoint/account scope. Return HTTP 429 and `Retry-After` for requests over the approved limit.

#### Scope

- Only the endpoints, key scope, quota, burst, and refill behavior approved after Issue 15.
- Measure overhead, false rejections, counter contention, and impact on chat/read latency under swipe abuse.
- Preserve normal-use traffic headroom of at least 3× measured p99 rate and observed legitimate bursts.

#### Out of scope

- Bot detection, moderation policy, gateway deployment, Redis/Kafka, or multi-instance coordination.
- Any quota not explicitly approved from measured data.

#### Implementation hints

Do not select the counter store until the measured deployment and performance budget justify it. Keep overload responses and observability consistent with existing API errors.

#### Acceptance criteria

- [ ] Endpoint, principal/IP scope, rate, burst, refill, and restart semantics match the approved decision after Issue 15.
- [ ] Over-limit requests receive 429 with `Retry-After`; under-limit legitimate requests are not rejected above the 0.1% false-rejection budget.
- [ ] The limiter preserves required normal-use headroom and does not push chat/read p95 beyond the mixed-load budget.
- [ ] The limiter can be disabled/reverted without changing business data or Phase 1 behavior.

#### Testing requirements

- [ ] Test boundary, burst, refill, concurrent requests, restart behavior, and multiple-user isolation.
- [ ] Benchmark normal traffic and abusive swipe bursts; report overhead p95/p99, accepted/rejected RPS, counter contention, and chat/read impact.
- [ ] Use three independent Kaggle trials where benchmark comparison applies.

#### Dependencies

- Blocked by Issue 15: legitimate/abusive traffic evidence and quota recommendation.
- Requires explicit owner approval of quota and scope before implementation starts.

## Workstream H — Phase 2 acceptance

### 17. [QA] Run Phase 2 acceptance audit and publish results

**Proposed triage label:** `needs-triage` — ready after the experiment and applicable implementation issues are resolved.

#### Context

The approved spec sets numeric performance targets, correctness invariants, three-run reporting, and a fixed Kaggle envelope.

#### Problem

Individual experiment reports do not establish that the final candidate meets all applicable targets together or that Phase 1 invariants remain intact under mixed load.

#### Proposed solution

Run the final pinned candidate against the required controls and publish a pass/fail report with raw results, correctness audits, unresolved areas, and any ADRs for selected trade-offs.

#### Scope

- Re-run all applicable S1–S7 controls and the added sensitivity/chat mixed scenarios.
- Run three independent trials per final candidate and apply median/range and borderline rules.
- Audit all Phase 1 invariants and report each of the six quality areas as implemented, met without change, deferred for missing evidence, or failing.

#### Out of scope

- Making a design decision not supported by prior experiment results.
- Changing implementation while collecting acceptance evidence.
- Claiming Kaggle values are production SLAs.

#### Implementation hints

Pin the exact candidate commit and notebook revision. Close conditional implementation issues as not planned when experiments show no change is needed; do not leave them appearing ready or silently omit them.

#### Acceptance criteria

- [ ] The report identifies exact baseline/candidate commits, environment, settings, and raw result locations.
- [ ] Every applicable target is reported with median/range and pass/fail status.
- [ ] Every correctness assertion passes in every run; failures block acceptance.
- [ ] All six areas have an explicit outcome, including any deferred for missing legitimate-use data.
- [ ] Selected hard-to-reverse trade-offs have supporting ADRs; unselected options are not described as decisions.

#### Testing requirements

- [ ] Run required PostgreSQL integration/concurrency tests before benchmark acceptance.
- [ ] Re-run all applicable correctness audits on every Kaggle run.
- [ ] Verify borderline/high-variance results have additional runs and separate reporting.

#### Dependencies

- Blocked by Issues 2, 4, 6, 8, 10, 12, and 15.
- Also blocked by each implementation issue approved and selected from Issues 5, 7, 9, 11, 13, 14, and 16. Conditional implementation issues that are not warranted must be closed as not planned with evidence before this audit.

## Proposed dependency graph

```text
1 ──> 2 ──> 4 ──> 5 ──┐
│       ├──> 6 ──> 7 ─┤
│       └──> 8 ──> 9 ─┤
├──> 3 ─────> 8        │
│       └──> 10 ─> 11 ─┤
└──────────────────────┘
12 ──> 13 ─────────────┤
  └──> 14 ─────────────┤
15 ──> 16 ─────────────┤
2,4,6,8,10,12,15 ──────> 17
```

Issues 5, 7, 9, 11, 13, 14, and 16 are deliberately **not** proposed as `ready-for-agent`; their implementation choices depend on completed experiments or owner-provided rate-limit decisions. Proposed triage labels follow the repository's documented vocabulary; no new labels are requested.
