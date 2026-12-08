// Viewers polling the leaderboard (owner: B). Used by scenarios #1, #2, #7 and the lag grid.
import http from 'k6/http';
import { Counter } from 'k6/metrics';

export const options = {
  scenarios: {
    readers: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.READ_RATE || 300), timeUnit: '1s', duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 200, maxVUs: 3000,
    },
  },
};

// One counter per outcome, each added to on every request (0 or 1). k6 only pushes a series that got samples,
// so k6_http_reqs_total{status="0"} stays silent between bursts and rate() can't see a short burst of timeouts.
const ok = new Counter('leaderboard_ok');
const timedOut = new Counter('leaderboard_timeout');
const serverError = new Counter('leaderboard_5xx');

export default function () {
  // A viewer's app gives up after 2 s and polls again on the next tick.
  const res = http.get(`${__ENV.BASE_URL}/leaderboard`, { timeout: '2s', tags: { name: 'leaderboard' } });
  ok.add(res.status === 200 ? 1 : 0);
  timedOut.add(res.status === 0 ? 1 : 0);
  serverError.add(res.status >= 500 ? 1 : 0);
}
