import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend, Rate } from 'k6/metrics';

// ============================================================================
// Custom Metrics Definition
// ============================================================================
const transactionsAccepted = new Counter('transactions_accepted');
const transactionsRejected4xx = new Counter('transactions_rejected_4xx');
const transactionsRateLimited = new Counter('transactions_rate_limited');
const transactionsFailed5xx = new Counter('transactions_failed_5xx');
const transactionSuccessRate = new Rate('transaction_success_rate');
const transactionLatencyTrend = new Trend('transaction_duration_ms', true);

// ============================================================================
// Configuration & Scenarios
// ============================================================================
export const options = {
  scenarios: {
    // Phase 1: Warm-up & Smoke Test (5 VUs for 30s)
    smoke_warmup: {
      executor: 'constant-vus',
      vus: 5,
      duration: '30s',
      startTime: '0s',
      gracefulStop: '5s',
      tags: { scenario: 'smoke_warmup' },
    },
    // Phase 2: Ramp-up Concurrency & Sustained Load Test (up to 100 VUs)
    ramp_up_load: {
      executor: 'ramping-vus',
      startTime: '35s',
      stages: [
        { duration: '30s', target: 20 },  // Ramp to 20 VUs
        { duration: '1m',  target: 50 },  // Ramp to 50 VUs
        { duration: '1m',  target: 100 }, // Sustained load at 100 VUs
        { duration: '30s', target: 0 },   // Graceful cooldown
      ],
      gracefulRampDown: '10s',
      tags: { scenario: 'ramp_up_load' },
    },
    // Phase 3: Sudden Spike Test (Burst to 150 VUs)
    spike_test: {
      executor: 'ramping-vus',
      startTime: '3m 45s',
      stages: [
        { duration: '10s', target: 10 },  // Baseline
        { duration: '15s', target: 150 }, // Rapid burst to 150 VUs
        { duration: '30s', target: 150 }, // Hold high concurrency
        { duration: '15s', target: 10 },  // Drop down
        { duration: '10s', target: 0 },   // Cooldown
      ],
      gracefulRampDown: '10s',
      tags: { scenario: 'spike_test' },
    },
  },
  thresholds: {
    'http_req_duration{status:202}': ['p(50)<50', 'p(95)<150', 'p(99)<300'],
    'http_req_failed': ['rate<0.01'],
    'transaction_success_rate': ['rate>0.99'],
    'checks': ['rate>0.99'],
    'transactions_accepted': ['count>0'],
  },
};

// ============================================================================
// Realistic Data Generators (RFC 4122 UUID, Accounts, Amounts, Currencies)
// ============================================================================

/**
 * Generate RFC 4122 version 4 compliant UUID
 */
function generateUUID() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function (c) {
    const r = (Math.random() * 16) | 0;
    const v = c === 'x' ? r : (r & 0x3) | 0x8;
    return v.toString(16);
  });
}

const ACCOUNT_POOL = [
  'ACC-100001', 'ACC-100002', 'ACC-100003', 'ACC-100004', 'ACC-100005',
  'ACC-200010', 'ACC-200020', 'ACC-200030', 'ACC-300050', 'ACC-400080',
  'ACC-500100', 'ACC-600200', 'ACC-700300', 'ACC-800400', 'ACC-900500'
];

const CURRENCIES = ['USD', 'EUR'];
const TRANSACTION_TYPES = ['DEBIT', 'CREDIT'];

/**
 * Generate dynamic, fully validated TransactionRequest payload
 */
function generateTransactionPayload() {
  const isExistingAccount = Math.random() > 0.3;
  const accountId = isExistingAccount
    ? ACCOUNT_POOL[Math.floor(Math.random() * ACCOUNT_POOL.length)]
    : `ACC-${Math.floor(100000 + Math.random() * 900000)}`;

  // Realistic amount between $1.00 and $5,000.00
  const amount = parseFloat((Math.random() * 4999 + 1).toFixed(2));
  const currency = CURRENCIES[Math.floor(Math.random() * CURRENCIES.length)];
  const type = TRANSACTION_TYPES[Math.floor(Math.random() * TRANSACTION_TYPES.length)];

  return {
    id: generateUUID(),
    accountId: accountId,
    amount: amount,
    currency: currency,
    type: type,
    timestamp: new Date().toISOString(),
    status: 'PENDING',
  };
}

// ============================================================================
// Setup Phase: Actuator Health Check
// ============================================================================
export function setup() {
  const baseUrl = __ENV.BASE_URL || 'http://localhost:8080';
  const healthUrl = `${baseUrl}/actuator/health`;

  console.log(`[SETUP] Verifying service health at ${healthUrl}...`);
  const res = http.get(healthUrl, {
    headers: { Accept: 'application/json' },
    timeout: '10s',
  });

  const isHealthy = res.status === 200;
  if (!isHealthy) {
    console.error(`[SETUP ERROR] Healthcheck failed with status: ${res.status}, body: ${res.body}`);
    throw new Error(`Target service at ${baseUrl} is NOT healthy (HTTP ${res.status}). Aborting load test.`);
  }

  let status = 'UNKNOWN';
  try {
    const jsonBody = JSON.parse(res.body);
    status = jsonBody.status;
  } catch (e) {
    console.warn('[SETUP WARNING] Unable to parse healthcheck JSON response.');
  }

  if (status !== 'UP') {
    throw new Error(`Target service status is '${status}' (expected 'UP'). Aborting load test.`);
  }

  console.log(`[SETUP SUCCESS] Target service is UP. Starting load test scenarios on ${baseUrl}...`);
  return { baseUrl: baseUrl };
}

// ============================================================================
// Virtual User (VU) Execution Iteration
// ============================================================================
export default function (data) {
  const baseUrl = (data && data.baseUrl) || __ENV.BASE_URL || 'http://localhost:8080';
  const payload = generateTransactionPayload();
  const correlationId = generateUUID();

  const params = {
    headers: {
      'Content-Type': 'application/json',
      'Accept': 'application/json',
      'X-Correlation-ID': correlationId,
    },
    tags: {
      name: 'POST /transactions',
    },
    timeout: '5s',
  };

  const startTime = Date.now();
  const res = http.post(`${baseUrl}/transactions`, JSON.stringify(payload), params);
  const latency = Date.now() - startTime;

  transactionLatencyTrend.add(latency);

  // Metrics Classification
  if (res.status === 202) {
    transactionsAccepted.add(1);
    transactionSuccessRate.add(1);
  } else {
    transactionSuccessRate.add(0);
    if (res.status === 429) {
      transactionsRateLimited.add(1);
    } else if (res.status >= 400 && res.status < 500) {
      transactionsRejected4xx.add(1);
    } else if (res.status >= 500) {
      transactionsFailed5xx.add(1);
    }
  }

  // Response Validations
  check(res, {
    'status is 202 Accepted': (r) => r.status === 202,
    'response has valid transaction ID': (r) => {
      try {
        const body = JSON.parse(r.body);
        return body.id === payload.id;
      } catch (e) {
        return false;
      }
    },
    'response status is PENDING': (r) => {
      try {
        const body = JSON.parse(r.body);
        return body.status === 'PENDING';
      } catch (e) {
        return false;
      }
    },
  });

  // VU Pacing: jittered sleep between 10ms and 50ms to simulate realistic client pacing
  sleep(0.01 + Math.random() * 0.04);
}

// ============================================================================
// Custom Summary Reporter
// ============================================================================
export function handleSummary(data) {
  const summaryOutput = {
    timestamp: new Date().toISOString(),
    metrics: {
      total_requests: data.metrics.http_reqs ? data.metrics.http_reqs.values.count : 0,
      failed_requests: data.metrics.http_req_failed ? data.metrics.http_req_failed.values.passes : 0,
      failure_rate: data.metrics.http_req_failed ? data.metrics.http_req_failed.values.rate : 0,
      transactions_accepted: data.metrics.transactions_accepted ? data.metrics.transactions_accepted.values.count : 0,
      transactions_rejected_4xx: data.metrics.transactions_rejected_4xx ? data.metrics.transactions_rejected_4xx.values.count : 0,
      transactions_rate_limited: data.metrics.transactions_rate_limited ? data.metrics.transactions_rate_limited.values.count : 0,
      transactions_failed_5xx: data.metrics.transactions_failed_5xx ? data.metrics.transactions_failed_5xx.values.count : 0,
      latency_p50_ms: data.metrics['http_req_duration{status:202}'] ? data.metrics['http_req_duration{status:202}'].values['p(50)'] : 0,
      latency_p95_ms: data.metrics['http_req_duration{status:202}'] ? data.metrics['http_req_duration{status:202}'].values['p(95)'] : 0,
      latency_p99_ms: data.metrics['http_req_duration{status:202}'] ? data.metrics['http_req_duration{status:202}'].values['p(99)'] : 0,
    },
    thresholds_passed: Object.keys(data.metrics)
      .filter((k) => data.metrics[k].thresholds)
      .every((k) => Object.values(data.metrics[k].thresholds).every((t) => t.ok)),
  };

  const textSummary = `
================================================================================
FINFLOW LOAD TEST EXECUTION SUMMARY
================================================================================
Executed At:            ${summaryOutput.timestamp}
Total HTTP Requests:    ${summaryOutput.metrics.total_requests}
Accepted (202):         ${summaryOutput.metrics.transactions_accepted}
Rejected (4xx):         ${summaryOutput.metrics.transactions_rejected_4xx}
Rate Limited (429):     ${summaryOutput.metrics.transactions_rate_limited}
Server Errors (5xx):    ${summaryOutput.metrics.transactions_failed_5xx}
Failure Rate:           ${(summaryOutput.metrics.failure_rate * 100).toFixed(2)}%

Latency Percentiles (202 Accepted):
  - p(50):              ${summaryOutput.metrics.latency_p50_ms.toFixed(2)} ms (Threshold: < 50 ms)
  - p(95):              ${summaryOutput.metrics.latency_p95_ms.toFixed(2)} ms (Threshold: < 150 ms)
  - p(99):              ${summaryOutput.metrics.latency_p99_ms.toFixed(2)} ms (Threshold: < 300 ms)

All Thresholds Passed:  ${summaryOutput.thresholds_passed ? 'YES [PASS]' : 'NO [FAIL]'}
================================================================================
`;

  return {
    stdout: textSummary,
    'load-test/summary-report.json': JSON.stringify(summaryOutput, null, 2),
  };
}
