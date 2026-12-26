import http from 'k6/http';
import { check } from 'k6';
import crypto from 'k6/crypto';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://localhost:8000').replace(/\/+$/, '');
const SECRET = __ENV.SECRET || 'whsec_test';
const RUN_ID = __ENV.RUN_ID || `${Date.now()}`;

const sentCount = new Counter('webhooks_sent');
const ok200Count = new Counter('webhooks_200');

export const options = {
  scenarios: {
    webhooks: {
      executor: 'constant-arrival-rate',
      rate: 20,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 20,
      maxVUs: 100,
    },
  },
};

export default function () {
  const seq = exec.scenario.iterationInTest + 1;
  const eventId = `load-${RUN_ID}-${seq}`;
  const body = JSON.stringify({
    event: 'payment.captured',
    id: eventId,
    seq: seq,
  });
  const signature = crypto.hmac('sha256', SECRET, body, 'hex');

  sentCount.add(1);
  const res = http.post(`${BASE_URL}/webhooks/1`, body, {
    headers: {
      'Content-Type': 'application/json',
      'X-Razorpay-Signature': signature,
      'x-razorpay-event-id': eventId,
    },
  });

  if (res.status === 200) {
    ok200Count.add(1);
  }
  check(res, { 'status is 200': (r) => r.status === 200 });
}

export function handleSummary(data) {
  const sent = data.metrics.webhooks_sent ? data.metrics.webhooks_sent.values.count : 0;
  const ok200 = data.metrics.webhooks_200 ? data.metrics.webhooks_200.values.count : 0;
  const p95 =
    data.metrics.http_req_duration && data.metrics.http_req_duration.values['p(95)'] !== undefined
      ? data.metrics.http_req_duration.values['p(95)'].toFixed(2)
      : 'n/a';

  const summary = [
    '',
    '=== HookRelay k6 Load Test Summary ===',
    `run_id    : ${RUN_ID}`,
    `prefix    : load-${RUN_ID}-`,
    `sent      : ${sent}`,
    `200_count : ${ok200}`,
    `p95 (ms)  : ${p95}`,
    '',
  ].join('\n');

  return { stdout: summary };
}
