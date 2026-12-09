// k6 load generator (owner: A).
// Run: docker compose run --rm k6 run -e PROFILE=steady -e RATE=1000 /load/vote.js
//
// Options (-e NAME=value):
//   PROFILE      steady | spike | readers   steady: RATE votes/s for DURATION
//                                            spike: 1 min at RATE -> 30 s at RATE x3 -> 3 min at RATE (scenario #4)
//                                            readers: steady votes + READERS viewers polling the leaderboard
//   RATE         votes/s (default 100)
//   DURATION     steady/readers duration (default 1m)
//   CONTESTANTS  number of contestants, ids 1..N (default 26)
//   ZIPF_S       Zipf exponent of the contestant choice (default 2: top 1 ~62%, top 3 ~85%)
//   DUP_SHARE    share of votes re-sent by a user who already voted, 0..1 (default 0; scenario #5)
//   RETRY        none | immediate | backoff (default backoff)
//   MAX_ATTEMPTS attempts per vote including the first (default 6)
//   TIMEOUT_MS   per-request timeout (default 2000)
//   READERS      leaderboard viewers, each polls every POLL_S seconds (default 0; 5000 with PROFILE=readers)
//   POLL_S       leaderboard poll interval (default 2)
//   MAX_VUS      VU cap for the arrival-rate executors (default 3000)
//   PRE_VUS      VUs created before the start (default RATE/4, min 100); creating VUs mid-run costs k6 CPU
import http from 'k6/http';
import exec from 'k6/execution';
import { sleep } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const PROFILE = __ENV.PROFILE || 'steady';
const RATE = Number(__ENV.RATE || 100);
const DURATION = __ENV.DURATION || '1m';
const CONTESTANTS = Number(__ENV.CONTESTANTS || 26);
const ZIPF_S = Number(__ENV.ZIPF_S || 2);
const DUP_SHARE = Number(__ENV.DUP_SHARE || 0);
const RETRY = __ENV.RETRY || 'backoff';
const MAX_ATTEMPTS = RETRY === 'none' ? 1 : Number(__ENV.MAX_ATTEMPTS || 6);
const TIMEOUT_MS = Number(__ENV.TIMEOUT_MS || 2000);
const READERS = Number(__ENV.READERS || (PROFILE === 'readers' ? 5000 : 0));
const POLL_S = Number(__ENV.POLL_S || 2);
const MAX_VUS = Number(__ENV.MAX_VUS || 3000);
const PRE_VUS = Number(__ENV.PRE_VUS || 0);

// Votes users want to send, without retries -> k6_votes_offered_total.
const offered = new Counter('votes_offered');
// Votes the client saw confirmed (202, or 409 = already counted) -> k6_votes_ok_total, i.e. goodput.
const ok = new Counter('votes_ok');
// Votes the client gave up on after MAX_ATTEMPTS or a 4xx -> k6_votes_failed_total.
const failed = new Counter('votes_failed');

// --- load profile ---------------------------------------------------------------

function voters() {
  const base = { exec: 'vote', timeUnit: '1s', preAllocatedVUs: Math.min(MAX_VUS, PRE_VUS || Math.max(100, Math.ceil(RATE / 4))),
                 maxVUs: MAX_VUS };
  if (PROFILE === 'spike') {
    return { ...base, executor: 'ramping-arrival-rate', startRate: RATE, stages: [
      { target: RATE, duration: '1m' },
      { target: RATE * 3, duration: '1s' },
      { target: RATE * 3, duration: '30s' },
      { target: RATE, duration: '1s' },
      { target: RATE, duration: '3m' },
    ] };
  }
  return { ...base, executor: 'constant-arrival-rate', rate: RATE, duration: DURATION };
}

const scenarios = { voters: voters() };
if (READERS > 0) {
  // READERS viewers polling every POLL_S seconds = READERS / POLL_S requests per second.
  scenarios.readers = { executor: 'constant-arrival-rate', exec: 'read', rate: Math.ceil(READERS / POLL_S),
                        timeUnit: '1s', duration: DURATION, preAllocatedVUs: 100, maxVUs: MAX_VUS };
}

export const options = {
  scenarios,
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

// --- Zipf choice of contestant ----------------------------------------------------
// Contestant k gets weight 1 / k^s, so contestant 1 is the favourite, 2 the runner-up, and so on.

function zipfCdf(n, s) {
  const weights = Array.from({ length: n }, (_, k) => 1 / Math.pow(k + 1, s));
  const total = weights.reduce((a, b) => a + b, 0);
  let acc = 0;
  return weights.map((w) => (acc += w / total));
}

const CDF = zipfCdf(CONTESTANTS, ZIPF_S);

function pickContestant() {
  const r = Math.random();
  let lo = 0;
  let hi = CDF.length - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (CDF[mid] < r) lo = mid + 1; else hi = mid;
  }
  return lo + 1;
}

// --- run setup ------------------------------------------------------------------

export function setup() {
  const top = [0, 1, 2].map((k) => ({
    contestant_id: k + 1,
    share: Math.round((CDF[k] - (k ? CDF[k - 1] : 0)) * 1000) / 10 + '%',
  }));
  console.log(`profile=${PROFILE} rate=${RATE} retry=${RETRY} zipf_s=${ZIPF_S} top 3: ${JSON.stringify(top)}`);
  // Unique per run, so a rerun does not hit the voted: keys left by the previous one.
  return { runId: __ENV.RUN_ID || Date.now().toString(36) };
}

// --- voters ---------------------------------------------------------------------

// 409 = already voted, the client treats it as success; keeps http_req_failed meaningful.
const PARAMS = { headers: { 'Content-Type': 'application/json' }, timeout: `${TIMEOUT_MS}ms`,
                 tags: { name: 'POST /vote' }, responseCallback: http.expectedStatuses(202, 409) };
const myVoters = [];   // users this VU already sent a vote for, for DUP_SHARE

function retryDelay(attempt, res) {
  if (RETRY !== 'backoff') return 0;
  const capped = Math.min(10, 0.1 * Math.pow(2, attempt));   // 0.1, 0.2, 0.4 ... 10 s
  const jitter = Math.random() * capped;                      // full jitter
  const retryAfter = Number(res.headers['Retry-After'] || 0);
  return Math.max(jitter, retryAfter);
}

export function vote(data) {
  offered.add(1);
  let userId;
  if (DUP_SHARE > 0 && myVoters.length > 0 && Math.random() < DUP_SHARE) {
    userId = myVoters[Math.floor(Math.random() * myVoters.length)];
  } else {
    userId = `u-${data.runId}-${exec.scenario.iterationInTest}`;
    if (DUP_SHARE > 0 && myVoters.length < 1000) myVoters.push(userId);
  }
  const body = JSON.stringify({ user_id: userId, contestant_id: pickContestant() });

  for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
    const res = http.post(`${BASE_URL}/vote`, body, PARAMS);
    if (res.status === 202 || res.status === 409) {
      ok.add(1);
      return;
    }
    // 400 / 403: retrying won't help. 0 = timeout or connection error; 429, 5xx: retry.
    if (res.status === 400 || res.status === 403) break;
    const delay = retryDelay(attempt, res);
    if (delay > 0 && attempt + 1 < MAX_ATTEMPTS) sleep(delay);
  }
  failed.add(1);
}

// --- leaderboard readers ----------------------------------------------------------

const READ_PARAMS = { timeout: `${TIMEOUT_MS}ms`, tags: { name: 'GET /leaderboard' } };

export function read() {
  http.get(`${BASE_URL}/leaderboard`, READ_PARAMS);
}
