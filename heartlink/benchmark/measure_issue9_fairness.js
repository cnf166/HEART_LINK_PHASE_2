import http from 'k6/http';
import { Counter, Trend } from 'k6/metrics';
import exec from 'k6/execution';

const PLAN = JSON.parse(open(__ENV.ISSUE9_PLAN_FILE));
const SEED = JSON.parse(open(__ENV.ISSUE9_SEED_FILE));
const PREALLOCATED = Number(__ENV.ISSUE9_PREALLOCATED_VUS || 0);
const MAX_VUS = Number(__ENV.ISSUE9_MAX_VUS || 0);
const WARMUP_ONLY = __ENV.ISSUE9_WARMUP_ONLY === '1';
if (!PREALLOCATED || !MAX_VUS || MAX_VUS < PREALLOCATED) {
    throw new Error('ISSUE9_PREALLOCATED_VUS and ISSUE9_MAX_VUS are required; no implicit rate reduction');
}

const OPERATIONS = ['recommendations', 'swipes', 'matches', 'chat_reads', 'message_sends'];
const operations = new Map(OPERATIONS.map((name) => [name, {
    started: new Counter(`started_${name}`), completed: new Counter(`completed_${name}`),
    rejected: new Counter(`rejected_${name}`), timedOut: new Counter(`timed_out_${name}`),
    failed: new Counter(`failed_${name}`), delayed: new Counter(`delayed_started_${name}`),
    lag: new Trend(`start_lag_${name}`, true), latency: new Trend(`latency_${name}`, true),
}]));

const scenarios = {};
for (const name of OPERATIONS) {
    const count = WARMUP_ONLY ? PLAN.warmup_counts[name] : PLAN.planned_counts[name];
    if (!count) continue;
    scenarios[`issue9_${name}`] = {
        executor: 'constant-arrival-rate',
        startTime: '0s',
        duration: `${WARMUP_ONLY ? PLAN.warmup_s : PLAN.duration_s}s`,
        rate: count,
        timeUnit: `${WARMUP_ONLY ? PLAN.warmup_s : PLAN.duration_s}s`,
        preAllocatedVUs: PREALLOCATED,
        maxVUs: MAX_VUS,
        gracefulStop: '30s',
        tags: { operation: name },
    };
}

export const options = {
    discardResponseBodies: false,
    scenarios,
    summaryTrendStats: ['count', 'avg', 'min', 'med', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

function tokenFor(uid) {
    const token = SEED.tokens[String(uid)] || SEED.tokens[uid];
    if (!token) throw new Error(`Missing synthetic bearer token for user ${uid}`);
    return token;
}

function request(operation, method, path, uid, body) {
    const metrics = operations.get(operation);
    const target = `${SEED.base_url}${path}`;
    const headers = { Authorization: `Bearer ${tokenFor(uid)}`, 'Content-Type': 'application/json' };
    const start = Date.now();
    const runOffsetMs = start - __RUN_START_EPOCH_MS;
    const plannedCount = WARMUP_ONLY ? PLAN.warmup_counts[operation] : PLAN.planned_counts[operation];
    // Warmup is a separate k6 process. The measurement schedule starts at zero
    // for this process and must not inherit the prior warmup duration.
    const planned = (WARMUP_ONLY ? PLAN.warmup_s : PLAN.duration_s) * 1000 *
        (exec.scenario.iterationInTest / plannedCount);
    const lag = runOffsetMs - planned;
    metrics.started.add(1);
    metrics.lag.add(lag);
    if (lag > 0) metrics.delayed.add(1);
    let response;
    try {
        response = http.request(method, target, body === null ? null : JSON.stringify(body),
            { headers, timeout: __ENV.ISSUE9_HTTP_TIMEOUT || '30s', tags: { operation, name: `${method} ${path}` } });
    } catch (_) {
        metrics.failed.add(1);
        return;
    }
    metrics.latency.add(response.timings.duration);
    if (response.status > 0) {
        metrics.completed.add(1);
        if (response.status < 200 || response.status >= 300) metrics.rejected.add(1);
    } else if (response.error_code === 1050 || /timeout/i.test(response.error || '')) {
        metrics.timedOut.add(1);
    } else {
        metrics.failed.add(1);
    }
}

function userAt(iteration) {
    const active = SEED.active_user_count;
    return 1 + ((iteration + PLAN.seed) % active);
}

function swipePair(iteration) {
    // Unique unordered pairs by Cantor triangular indexing; consecutive operations
    // exercise both directions of each pair. The pool contains only seeded users.
    const pair = Math.floor(iteration / 2);
    const lower = Math.floor((Math.sqrt(8 * pair + 1) - 1) / 2);
    const higher = pair - lower * (lower + 1) / 2;
    const a = lower + 1;
    const b = higher + 2;
    return iteration % 2 === 0 ? [a, b] : [b, a];
}

let __RUN_START_EPOCH_MS = 0;
export function setup() {
    __RUN_START_EPOCH_MS = Date.now();
    return { run_start_epoch_ms: __RUN_START_EPOCH_MS };
}

export default function (setupData) {
    __RUN_START_EPOCH_MS = setupData.run_start_epoch_ms;
    const operation = exec.scenario.name.replace(/^issue9_/, '');
    const index = exec.scenario.iterationInTest;
    const uid = userAt(index);
    switch (operation) {
        case 'recommendations':
            request(operation, 'GET', '/api/v1/recommendations?limit=20', uid, null); return;
        case 'swipes': {
            const [swiper, target] = swipePair(index);
            request(operation, 'POST', '/api/v1/swipes', swiper,
                { target_id: target, action: ((index + PLAN.seed) % 5 < 2) ? 'like' : 'pass' }); return;
        }
        case 'matches':
            request(operation, 'GET', '/api/v1/matches?limit=20&offset=0', uid, null); return;
        case 'chat_reads':
        case 'message_sends': {
            const chats = SEED.chats[String(uid)] || SEED.chats[uid] || [];
            if (!chats.length) throw new Error(`No seeded active matches for chat user ${uid}`);
            const matchId = chats[index % chats.length];
            const path = `/api/v1/matches/${matchId}/messages`;
            if (operation === 'chat_reads') request(operation, 'GET', `${path}?limit=20`, uid, null);
            else request(operation, 'POST', path, uid,
                { content: `issue9-${PLAN.seed}-${operation}-${index}`, idempotency_key: Math.floor(Math.random() * 2 ** 32) - 2 ** 31 });
            return;
        }
        default: throw new Error(`Unknown Issue #9 operation ${operation}`);
    }
}

export function handleSummary(data) {
    const metrics = {};
    const metricValues = (name) => data.metrics[name]?.values ?? null;
    for (const operation of OPERATIONS) {
        const metric = (name) => metricValues(name)?.count ?? 0;
        const planned = WARMUP_ONLY ? PLAN.warmup_counts[operation] : PLAN.planned_counts[operation];
        const started = metric(`started_${operation}`);
        metrics[operation] = {
            scheduled: planned,
            started,
            completed: metric(`completed_${operation}`),
            rejected: metric(`rejected_${operation}`),
            timed_out: metric(`timed_out_${operation}`),
            failed: metric(`failed_${operation}`),
            dropped: planned - started,
            delayed_started: metric(`delayed_started_${operation}`),
            target_rate_per_second: WARMUP_ONLY ? planned / PLAN.warmup_s : PLAN.target_rates[operation],
            actual_started_rate_per_second: started / (WARMUP_ONLY ? PLAN.warmup_s : PLAN.duration_s),
            configured_share: PLAN.configured_shares[operation],
            actual_started_share: started / Math.max(1, OPERATIONS.reduce((n, op) => n + metric(`started_${op}`), 0)),
            start_lag: metricValues(`start_lag_${operation}`),
            latency: metricValues(`latency_${operation}`),
        };
        metrics[operation].in_flight = started - metrics[operation].completed -
            metrics[operation].timed_out - metrics[operation].failed;
    }
    return {
        [__ENV.ISSUE9_SUMMARY_FILE || 'issue9-summary.json']: JSON.stringify({
            metadata: { ...PLAN, benchmark_driver_reference_sha: PLAN.benchmark_driver_reference_sha,
                result_generated_utc: new Date().toISOString(), k6_version: __ENV.K6_VERSION || 'record externally' },
            k6_dropped_iterations_total: metricValues('dropped_iterations')?.count ?? null,
            metrics,
        }, null, 2),
        stdout: `Issue #9 ${PLAN.mode} run finished\n`,
    };
}
