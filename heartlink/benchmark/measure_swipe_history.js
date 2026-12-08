// k6 measure_swipe_history scenario for bench.ipynb: GET /recommendations for probe users with a given swipe count.
// Closed loop: CONC clients each send the next request when the previous one returns. Requests in the warmup are not measured.
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Rate, Trend } from 'k6/metrics';
import { SharedArray } from 'k6/data';

const SEED = new SharedArray('seed', () => [JSON.parse(open('./seed.json'))])[0];
const C = SEED.cfg;

const completed = new Counter('completed');
const errors = new Rate('errors');
const lat = new Trend('lat', true);

export const options = {
    scenarios: { probe: { executor: 'constant-vus', vus: C.conc, duration: `${C.warmup + C.duration}s` } },
    summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max', 'count'],
};

export default function () {
    const uid = SEED.probes[Math.floor(Math.random() * SEED.probes.length)];
    // probes swiped ids 1..after in order, so `after` is where their client cursor would be; builds without a cursor ignore it
    const res = http.get(`${C.base}/api/v1/recommendations?limit=${C.limit}&after=${C.after}`,
        { headers: { Authorization: `Bearer ${SEED.tokens[uid]}` }, timeout: '30s' });
    if (Date.now() - exec.scenario.startTime >= C.warmup * 1000) {
        completed.add(1);
        lat.add(res.timings.duration);
        errors.add(res.status !== 200);
    }
}

export function handleSummary(data) {
    return { 'results/k6-summary.json': JSON.stringify(data, null, 1), stdout: 'k6 finished\n' };
}
