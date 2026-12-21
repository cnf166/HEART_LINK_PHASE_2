// k6 simulate_traffic scenario for bench.py: user behavior model (sessions of swiping and chatting).
// bench.py writes seed.json (settings, tokens, seeded chats) next to this file and runs k6 on it.
// Each VU simulates every WORKERS-th active user; requests are fired at their scheduled time without
// waiting for earlier responses (open-loop).
import http from 'k6/http';
import { Counter, Rate, Trend } from 'k6/metrics';
import { setTimeout } from 'k6/timers';
import { SharedArray } from 'k6/data';

type Rng = () => number;

interface Cfg {
    base: string; t0: number; warmup: number; duration: number; drain: number; lead: number;
    users: number; workers: number; seed: number; n_users: number;
    cycle_s: number; swipe_share: number; swipe_gap: [number, number]; like_p: number; recs_limit: number;
    poll_s: number; send_s: number; matches_s: number; notif_s: number; session_s: number;
    refresh_s: number; unmatch_s: number; profile_s: number;
    targets: 'recommendations' | 'hot'; hot_share: number; hot_n: number; hot_zipf: number;
    max_inflight: number;   // per VU
}

interface Seed {
    cfg: Cfg;
    tokens: Record<string, string>;
    refresh: Record<string, string>;
    chats: Record<string, number[]>;
    hist_before: Record<string, number>;
    int_keys: boolean;   // chat idempotency_key as a 32-bit integer (#36), else a UUID (#15)
}

interface UserState {
    uid: number;
    recs: number[];
    seen: Set<number>;
    fetching: boolean;
    chats: number[];
    chat: number | null;
    refresh: string;
}

const SEED: Seed = new SharedArray('seed', () => [JSON.parse(open('./seed.json'))])[0] as Seed;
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
const dropped = new Counter('dropped');

// Thresholds that always pass make k6 report sub-metrics in the summary: per endpoint, and swipes per target kind.
const thresholds: Record<string, string[]> = { lag: ['max>=0'], dropped: ['count>=0'] };
const selectors = ENDPOINTS.map((e) => `endpoint:${e}`).concat(['endpoint:swipe,target:hot', 'endpoint:swipe,target:cold']);
for (const s of selectors) {
    thresholds[`offered{${s}}`] = ['count>=0'];
    thresholds[`completed{${s}}`] = ['count>=0'];
    thresholds[`errors{${s}}`] = ['rate>=0'];
    thresholds[`lat{${s}}`] = ['max>=0'];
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

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

function rng(seed: number): Rng {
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
const uniform = (r: Rng, lo: number, hi: number) => lo + (hi - lo) * r();

type Event = [number, number, string];

function buildSchedule(u: number, ev: Event[]) {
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
        ['refresh', C.refresh_s], ['unmatch', C.unmatch_s], ['profile', C.profile_s]] as [string, number][]) {
        for (let t = uniform(r, 0, period); t < T_END; t += period) ev.push([t, u, kind]);
    }
}

let pending = 0;
const DROPPED = { status: 0 } as any;   // stands in for the response of a request that was not sent

async function call(endpoint: string, t: number, method: string, path: string, uid: number | null, body: object | null,
                    ok: number[], wantBody = false, extraTags: Record<string, string> = {}) {
    const measured = t >= C.warmup && t < T_END;
    const tags = { endpoint, ...extraTags };
    if (measured) {
        offered.add(1, tags);
        lag.add(Date.now() - (T0 + t * 1000));
    }
    if (pending >= C.max_inflight) {
        // an overloaded server must not make the client pile up connections; the request counts as a failed one
        if (measured) {
            dropped.add(1, tags);
            errors.add(true, tags);
        }
        return DROPPED;
    }
    const headers: Record<string, string> = { 'Content-Type': 'application/json' };
    if (uid !== null) headers.Authorization = `Bearer ${SEED.tokens[uid]}`;
    pending++;
    let res;
    try {
        res = await http.asyncRequest(method, BASE + path, body === null ? null : JSON.stringify(body),
            { headers, timeout: '30s', responseType: wantBody ? 'text' : 'none', tags: { ...tags, name: endpoint } });
    } finally {
        pending--;
    }
    if (measured) {
        if (res.status > 0) {
            completed.add(1, tags);
            const tm = res.timings;
            lat.add(tm.blocked + tm.connecting + tm.tls_handshaking + tm.sending + tm.waiting + tm.receiving, tags);
        }
        errors.add(!ok.includes(res.status), tags);
    }
    return res;
}

function openStream(u: number, until: number) {
    const seconds = Math.max(1, Math.round((until - Date.now()) / 1000));
    http.asyncRequest('GET', `${BASE}/api/v1/notifications/stream`, null, {
        headers: { Authorization: `Bearer ${SEED.tokens[u]}`, Accept: 'text/event-stream' },
        timeout: `${seconds}s`, responseType: 'none', tags: { endpoint: 'stream', name: 'stream' },
    }).then((res) => {
        // the stream stays open until the client timeout at the end of the run (error 1050)
        if (res.status === 200 || res.error_code === 1050) sseHeld.add(1); else sseFailed.add(1);
    });
}

async function fetchRecs(s: UserState, t: number) {
    s.fetching = true;
    try {
        const res = await call('recommendations', t, 'GET', `/api/v1/recommendations?limit=${C.recs_limit}`, s.uid, null, [200], true);
        if (res.status === 200) {
            for (const it of (res.json() as { items: { id: number }[] }).items) {
                if (!s.seen.has(it.id) && !s.recs.includes(it.id)) s.recs.push(it.id);
            }
        }
    } catch (e) {
        // a malformed page leaves the buffer as it was
    } finally {
        s.fetching = false;
    }
}

/** Chooses the profile a user swipes next. */
interface TargetPicker {
    next(s: UserState, t: number, r: Rng): number;
}

/** Swipes through the user's recommendations, as the app serves them. */
class RecommendationTargets implements TargetPicker {
    next(s: UserState, t: number, r: Rng) {
        if (s.recs.length <= 5 && !s.fetching) fetchRecs(s, t);
        // fall back to a random profile if the recommendation page has not arrived yet
        return s.recs.length ? s.recs.shift()! : 1 + Math.floor(r() * C.n_users);
    }
}

/** Sends a share of swipes to the hot profiles, the hot_n highest user ids (Zipf by rank, rank 1 = n_users); the rest come from recommendations. */
class HotProfileTargets implements TargetPicker {
    private readonly recs = new RecommendationTargets();
    private readonly weights = Array.from({ length: C.hot_n }, (_, i) => Math.pow(i + 1, -C.hot_zipf));

    next(s: UserState, t: number, r: Rng) {
        if (r() < C.hot_share) {
            // only hot profiles this user has not swiped yet, so hot swipes are new swipes rather than 409s
            let total = 0;
            for (let i = 0; i < C.hot_n; i++) if (!s.seen.has(C.n_users - i)) total += this.weights[i];
            let x = r() * total;
            for (let i = 0; i < C.hot_n && total > 0; i++) {
                if (s.seen.has(C.n_users - i)) continue;
                x -= this.weights[i];
                if (x <= 0) return C.n_users - i;
            }
        }
        return this.recs.next(s, t, r);
    }
}

const PICKER: TargetPicker = C.targets === 'hot' ? new HotProfileTargets() : new RecommendationTargets();

function swipe(s: UserState, t: number, r: Rng) {
    const target = PICKER.next(s, t, r);
    if (target === s.uid) return;
    s.seen.add(target);
    const action = r() < C.like_p ? 'like' : 'pass';
    call('swipe', t, 'POST', '/api/v1/swipes', s.uid, { target_id: target, action }, [201, 409], false,
        { target: C.targets === 'hot' && target > C.n_users - C.hot_n ? 'hot' : 'cold' });
}

async function login(s: UserState, t: number) {
    const res = await call('login', t, 'POST', '/api/v1/auth/login', null,
        { email: `u${s.uid}@bench.test`, password: '123456' }, [200], true);
    if (res.status === 200) s.refresh = (res.json() as { refresh_token: string }).refresh_token;
    await call('profile_get', t, 'GET', '/api/v1/users/me', s.uid, null, [200]);
}

async function refresh(s: UserState, t: number) {
    const res = await call('refresh', t, 'POST', '/api/v1/auth/refresh', null, { refresh_token: s.refresh }, [200], true);
    if (res.status === 200) s.refresh = (res.json() as { refresh_token: string }).refresh_token;
}

function dispatch(s: UserState, kind: string, t: number, r: Rng) {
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
            if (s.chat !== null) call('chat_send', t, 'POST', `/api/v1/matches/${s.chat}/messages`, s.uid, { content: 'hello ' + 'x'.repeat(40), idempotency_key: SEED.int_keys ? Math.floor(Math.random() * 2 ** 32) - 2 ** 31 : crypto.randomUUID() }, [201, 404]);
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

const ORDER: Record<string, number> = { chat_close: 0, chat_open: 1 };   // chat_open before same-time polls; chat_close after the previous block

export default async function () {
    const users: number[] = [];
    for (let u = __VU; u <= C.users; u += C.workers) users.push(u);
    const events: Event[] = [];
    for (const u of users) buildSchedule(u, events);
    events.sort((a, b) => a[0] - b[0] || (ORDER[a[2]] ?? 2) - (ORDER[b[2]] ?? 2));
    const states = new Map<number, UserState>(users.map((u) => [u, {
        uid: u, recs: [], seen: new Set<number>(), fetching: false,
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
        dispatch(states.get(u)!, kind, t, r);
    }
    const end = T0 + T_END * 1000 - Date.now();
    if (end > 0) await sleep(end);
    const drainUntil = Date.now() + C.drain * 1000;
    while (pending > 0 && Date.now() < drainUntil) await sleep(100);
}

export function handleSummary(data: object) {
    return { 'k6-summary.json': JSON.stringify(data, null, 1), stdout: 'k6 finished\n' };
}
