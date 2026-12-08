// k6 load generator (owner: A). Run: docker compose run --rm k6 run -e PROFILE=steady -e RATE=1000 /load/vote.js
import http from 'k6/http';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const RATE = Number(__ENV.RATE || 100);
// Logical votes users want to send, without retries -> k6_votes_offered_total.
const offered = new Counter('votes_offered');

// TODO(A): PROFILE=steady|spike|readers (spike: 1 min 60% -> 30 s x3 -> 3 min 60% of the ceiling),
//   Zipf contestant choice, unique user ids, RETRY=none|immediate|backoff with TIMEOUT_MS.
export const options = {
  scenarios: {
    voters: { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: '30s',
              preAllocatedVUs: 50, maxVUs: 2000 },
  },
};

export default function () {
  offered.add(1);
  const body = JSON.stringify({ user_id: `u${__VU}-${__ITER}`, contestant_id: 1 });
  http.post(`${BASE_URL}/vote`, body, { headers: { 'Content-Type': 'application/json' } });
}
