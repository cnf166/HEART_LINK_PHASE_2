// k6 measure_simulated_traffic scenario for bench.ipynb: user behavior model (sessions of swiping and chatting).
// The notebook writes seed.json (settings, tokens, seeded chats) next to this file and runs k6 on it.
// Each VU simulates every WORKERS-th active user; requests are fired at their scheduled time without
// waiting for earlier responses (open-loop).
import http from 'k6/http';
import { Counter, Rate, Trend } from 'k6/metrics';
import { setTimeout } from 'k6/timers';
import { SharedArray } from 'k6/data';

const SEED = new SharedArray('seed', () => [JSON.parse(open('./seed.json'))])[0];
const C = SEED.cfg;
const BASE = C.base;
const T0 = C.t0 * 1000;                 // epoch ms at which the schedule starts
const T_END = C.warmup + C.duration;    // schedule length in seconds

const ENDPOINTS = ['swipe', 'recommendations', 'chat_poll', 'chat_send', 'chat_history', 'matches',
    'notifications', 'login', 'profile_get', 'refresh', 'unmatch', 'profile_update'];

const offered = new Counter('offered');
const completed = new Counter('completed');
const errors = new Rate('errors');
const lat = new Trend('lat', true);
const lag = new Trend('lag', true);
const sseHeld = new Counter('sse_held');
const sseFailed = new Counter('sse_failed');

// Thresholds that always pass make k6 report per-endpoint sub-metrics in the summary.
const thresholds = { lag: ['max>=0'] };
for (const e of ENDPOINTS) {
    thresholds[`offered{endpoint:${e}}`] = ['count>=0'];
    thresholds[`completed{endpoint:${e}}`] = ['count>=0'];
    thresholds[`errors{endpoint:${e}}`] = ['rate>=0'];
    thresholds[`lat{endpoint:${e}}`] = ['max>=0'];
}

export const options = {
    scenarios: {
        users: {
            executor: 'per-vu-iterations', vus: C.workers, iterations: 1,
            maxDuration: `${Math.ceil(C.lead + T_END + C.drain + 120)}s`,
        },
    },
    thresholds,
    summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max', 'count'],
    // no per-URL tags: chat URLs contain match ids and would create one time series per match
    systemTags: ['status', 'method', 'name', 'scenario', 'error_code'],
};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function rng(seed) {
    // mulberry32: same schedule for every run with the same seed
    let a = seed >>> 0;
    return () => {
        a = (a + 0x6D2B79F5) >>> 0;
        let t = a;
        t = Math.imul(t ^ (t >>> 15), t | 1);
        t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
        return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
}
const uniform = (r, lo, hi) => lo + (hi - lo) * r();

function buildSchedule(u, ev) {
    const r = rng(C.seed * 100003 + u);
    const cycle = C.cycle_s;
    let c = -uniform(r, 0, cycle);
    while (c < T_END) {
        const sEnd = c + C.swipe_share * cycle;
        const chEnd = c + cycle;
        let t = c + uniform(r, C.swipe_gap[0], C.swipe_gap[1]);
        while (t < sEnd) {
            if (t >= 0) ev.push([t, u, 'swipe']);
            t += uniform(r, C.swipe_gap[0], C.swipe_gap[1]);
        }
        if (sEnd < T_END && chEnd > 0) ev.push([Math.max(sEnd, 0), u, 'chat_open']);   // includes chats in progress at t=0
        for (t = sEnd; t < chEnd; t += C.poll_s) if (t >= 0 && t < T_END) ev.push([t, u, 'poll']);
        for (t = sEnd + uniform(r, 0, C.send_s); t < chEnd; t += C.send_s) if (t >= 0 && t < T_END) ev.push([t, u, 'send']);
        if (chEnd >= 0 && chEnd < T_END) ev.push([chEnd, u, 'chat_close']);
        c = chEnd;
    }
    for (const [kind, period] of [['matches', C.matches_s], ['notifications', C.notif_s], ['session', C.session_s],
        ['refresh', C.refresh_s], ['unmatch', C.unmatch_s], ['profile', C.profile_s]]) {
        for (let t = uniform(r, 0, period); t < T_END; t += period) ev.push([t, u, kind]);
    }
}

let pending = 0;

async function call(endpoint, t, method, path, uid, body, ok, wantBody) {
    const measured = t >= C.warmup && t < T_END;
    if (measured) {
        offered.add(1, { endpoint });
        lag.add(Date.now() - (T0 + t * 1000));
    }
    const headers = { 'Content-Type': 'application/json' };
    if (uid !== null) headers.Authorization = `Bearer ${SEED.tokens[uid]}`;
    pending++;
    let res;
    try {
        res = await http.asyncRequest(method, BASE + path, body === null ? null : JSON.stringify(body),
            { headers, timeout: '30s', responseType: wantBody ? 'text' : 'none', tags: { endpoint, name: endpoint } });
    } finally {
        pending--;
    }
    if (measured) {
        if (res.status > 0) {
            completed.add(1, { endpoint });
            const tm = res.timings;
            lat.add(tm.blocked + tm.connecting + tm.tls_handshaking + tm.sending + tm.waiting + tm.receiving, { endpoint });
        }
        errors.add(!ok.includes(res.status), { endpoint });
    }
    return res;
}

function openStream(u, until) {
    const seconds = Math.max(1, Math.round((until - Date.now()) / 1000));
    http.asyncRequest('GET', `${BASE}/api/v1/notifications/stream`, null, {
        headers: { Authorization: `Bearer ${SEED.tokens[u]}`, Accept: 'text/event-stream' },
        timeout: `${seconds}s`, responseType: 'none', tags: { endpoint: 'stream', name: 'stream' },
    }).then((res) => {
        // the stream stays open until the client timeout at the end of the run (error 1050)
        if (res.status === 200 || res.error_code === 1050) sseHeld.add(1); else sseFailed.add(1);
    });
}

async function fetchRecs(s, t) {
    s.fetching = true;
    try {
        const res = await call('recommendations', t, 'GET', `/api/v1/recommendations?limit=${C.recs_limit}`, s.uid, null, [200], true);
        if (res.status === 200) {
            for (const it of res.json().items) if (!s.seen.has(it.id) && !s.recs.includes(it.id)) s.recs.push(it.id);
        }
    } catch (e) {
        // a malformed page leaves the buffer as it was
    } finally {
        s.fetching = false;
    }
}

function swipe(s, t, r) {
    if (s.recs.length <= 5 && !s.fetching) fetchRecs(s, t);
    // fall back to a random profile if the recommendation page has not arrived yet
    const target = s.recs.length ? s.recs.shift() : 1 + Math.floor(r() * C.n_users);
    if (target === s.uid) return;
    s.seen.add(target);
    const action = r() < C.like_p ? 'like' : 'pass';
    call('swipe', t, 'POST', '/api/v1/swipes', s.uid, { target_id: target, action }, [201, 409]);
}

async function login(s, t) {
    const res = await call('login', t, 'POST', '/api/v1/auth/login', null,
        { email: `u${s.uid}@bench.test`, password: '123456' }, [200], true);
    if (res.status === 200) s.refresh = res.json().refresh_token;
    await call('profile_get', t, 'GET', '/api/v1/users/me', s.uid, null, [200]);
}

async function refresh(s, t) {
    const res = await call('refresh', t, 'POST', '/api/v1/auth/refresh', null, { refresh_token: s.refresh }, [200], true);
    if (res.status === 200) s.refresh = res.json().refresh_token;
}

function dispatch(s, kind, t, r) {
    // state changes happen here, in schedule order; requests run concurrently
    switch (kind) {
        case 'swipe': return swipe(s, t, r);
        case 'chat_open':
            s.chat = s.chats.length ? s.chats[Math.floor(r() * s.chats.length)] : null;
            if (s.chat !== null) {
                call('chat_history', t, 'GET', `/api/v1/matches/${s.chat}/messages?limit=20&before=${SEED.hist_before[s.chat]}`, s.uid, null, [200, 404]);
            }
            return;
        case 'chat_close': s.chat = null; return;
        case 'poll':
            if (s.chat !== null) call('chat_poll', t, 'GET', `/api/v1/matches/${s.chat}/messages?limit=20`, s.uid, null, [200, 404]);
            return;
        case 'send':
            if (s.chat !== null) call('chat_send', t, 'POST', `/api/v1/matches/${s.chat}/messages`, s.uid, { content: 'hello ' + 'x'.repeat(40), idempotency_key: Math.floor(Math.random() * 2 ** 32) - 2 ** 31 }, [201, 404]);
            return;
        case 'matches': call('matches', t, 'GET', '/api/v1/matches?limit=20&offset=0', s.uid, null, [200]); return;
        case 'notifications': call('notifications', t, 'GET', '/api/v1/notifications?limit=20', s.uid, null, [200]); return;
        case 'session': login(s, t); return;
        case 'refresh': refresh(s, t); return;
        case 'unmatch': {
            if (!s.chats.length) return;
            const mid = s.chats.splice(Math.floor(r() * s.chats.length), 1)[0];
            if (s.chat === mid) s.chat = null;
            call('unmatch', t, 'DELETE', `/api/v1/matches/${mid}`, s.uid, null, [204, 404]);
            return;
        }
        case 'profile': call('profile_update', t, 'PATCH', '/api/v1/users/me', s.uid, { bio: `bio ${s.uid} ${Math.floor(t)}` }, [200]); return;
    }
}

const ORDER = { chat_close: 0, chat_open: 1 };   // chat_open before same-time polls; chat_close after the previous block

export default async function () {
    const users = [];
    for (let u = __VU; u <= C.users; u += C.workers) users.push(u);
    const events = [];
    for (const u of users) buildSchedule(u, events);
    events.sort((a, b) => a[0] - b[0] || (ORDER[a[2]] ?? 2) - (ORDER[b[2]] ?? 2));
    const states = new Map(users.map((u) => [u, {
        uid: u, recs: [], seen: new Set(), fetching: false,
        chats: Array.from(SEED.chats[u] || []), chat: null, refresh: SEED.refresh[u],
    }]));

    // one notification stream per user, opened during the lead-in before T0 and held to the end of the run
    const streamUntil = T0 + (T_END + C.drain) * 1000;
    for (const u of users) {
        openStream(u, streamUntil);
        await sleep(5);
    }

    const r = rng(C.seed * 7 + __VU);
    for (const [t, u, kind] of events) {
        const wait = T0 + t * 1000 - Date.now();
        // always yield, even when late, so responses are processed and connections reused
        await sleep(Math.max(0, wait));
        dispatch(states.get(u), kind, t, r);
    }
    const end = T0 + T_END * 1000 - Date.now();
    if (end > 0) await sleep(end);
    const drainUntil = Date.now() + C.drain * 1000;
    while (pending > 0 && Date.now() < drainUntil) await sleep(100);
}

export function handleSummary(data) {
    return { 'k6-summary.json': JSON.stringify(data, null, 1), stdout: 'k6 finished\n' };
}
