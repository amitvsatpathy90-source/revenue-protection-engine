/**
 * Load: signed Razorpay payment.captured webhooks against rpe-ingest.
 * Open model (fixed arrival rate), so a slow target cannot lower the load.
 */
import http from 'k6/http';
import crypto from 'k6/crypto';
import exec from 'k6/execution';
import {check} from 'k6';
import {Counter} from 'k6/metrics';

const TARGET_URL = __ENV.TARGET_URL || 'http://localhost:8084/webhooks/razorpay';
const SECRET = __ENV.WEBHOOK_SECRET;
const RATE = Number(__ENV.RATE || 20);              // unique events per second
const DURATION = __ENV.DURATION || '1m';
const ACCOUNTS = Number(__ENV.ACCOUNTS || 200);
const WRITE_RESULT_FILE = __ENV.WRITE_RESULT_FILE !== 'false';   // false on Fargate: no results dir
const RESEND_EVERY = 20;                            // 1 in 20 = 5% resends

// Velocity rule alerts above 100 events/account/60s; keep headroom.
const MAX_PER_ACCOUNT_PER_MIN = 90;

if (!SECRET) throw new Error('WEBHOOK_SECRET is required');
if ((RATE * 60) / ACCOUNTS > MAX_PER_ACCOUNT_PER_MIN) {
    throw new Error(`Raise ACCOUNTS to at least ${Math.ceil((RATE * 60) / MAX_PER_ACCOUNT_PER_MIN)}`);
}

const acceptedUnique = new Counter('webhook_accepted_unique');
const acceptedResends = new Counter('webhook_accepted_resends');

export const options = {
    scenarios: {
        webhooks: {
            executor: 'constant-arrival-rate',
            rate: RATE,
            timeUnit: '1s',
            duration: DURATION,
            preAllocatedVUs: Math.max(10, RATE * 3),      // covers a 3s stall without mid-test VU init
            maxVUs: Math.max(50, RATE * 5),               // covers a 5s response time
        },
    },
    thresholds: {
        checks: ['rate==1'],
        http_req_failed: ['rate==0'],
        http_req_duration: ['p(99)<2000'],
        dropped_iterations: ['count==0'],               // generator kept up with RATE
    },
    summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

/**
 * @returns {{runId: string}} run id shared by every VU, used to scope verification
 */
export function setup() {
    return {runId: __ENV.RUN_ID || `load${Date.now().toString(36)}`};
}

/**
 * @param {string} runId run identifier
 * @param {number} n     iteration number, unique across VUs
 * @returns {{body: string, params: object}} signed webhook request
 */
function buildWebhook(runId, n) {
    const body = JSON.stringify({
        event: 'payment.captured',
        created_at: Math.floor(Date.now() / 1000),       // fresh, avoids STALE
        payload: {
            payment: {
                entity: {
                    id: `pay_${runId}_${n}`,
                    amount: 50000,                             // constant: no z-score alerts
                    currency: 'INR',
                    notes: {accountId: `acct-${runId}-${n % ACCOUNTS}`},
                },
            },
        },
    });
    return {
        body,
        params: {
            headers: {
                'Content-Type': 'application/json',
                'X-Razorpay-Signature': crypto.hmac('sha256', SECRET, body, 'hex'),
                'X-Razorpay-Event-Id': `${runId}-${n}`,
            },
            timeout: '5s',                                 // Razorpay's webhook timeout
        },
    };
}

/**
 * Sends one unique event; resends a sample byte-for-byte to exercise dedup.
 */
export default function (data) {
    const n = exec.scenario.iterationInTest;
    const {body, params} = buildWebhook(data.runId, n);

    const first = http.post(TARGET_URL, body, params);
    const ok = check(first, {'accepted 200': (r) => r.status === 200});
    if (ok) acceptedUnique.add(1);

    if (ok && n % RESEND_EVERY === 0) {
        const again = http.post(TARGET_URL, body, params);
        if (check(again, {'resend 200': (r) => r.status === 200})) acceptedResends.add(1);
    }
}

/**
 * Writes the expected counts that verification compares against.
 * @param {object} data k6 end-of-test summary
 * @returns {object} output path to content map
 */
export function handleSummary(data) {
    const count = (name) => (data.metrics[name] ? data.metrics[name].values.count : 0);
    const result = {
        runId: data.setup_data.runId,
        rate: RATE,
        duration: DURATION,
        accounts: ACCOUNTS,
        acceptedUnique: count('webhook_accepted_unique'),
        acceptedResends: count('webhook_accepted_resends'),
        droppedIterations: count('dropped_iterations'),
        iterations: count('iterations'),
        requests: count('http_reqs'),
        failedRate: data.metrics.http_req_failed.values.rate,
        latencyMs: data.metrics.http_req_duration.values,
    };
    const json = `${JSON.stringify(result, null, 2)}\n`;

    // Compact on stdout (one log line); pretty file only when enabled.
    const out = {stdout: `${JSON.stringify(result)}\n`};
    if (WRITE_RESULT_FILE) out[`k6/results/${result.runId}.json`] = json;
    return out;
}
