import { check } from 'k6';
import http from 'k6/http';

const baseUrl = __ENV.BASE_URL || 'http://127.0.0.1:18080';
const rate = Number(__ENV.TASKS_PER_SECOND || 2);

if (![2, 4, 6].includes(rate)) {
    throw new Error('TASKS_PER_SECOND must be 2, 4, or 6');
}

export const options = {
    discardResponseBodies: true,
    summaryTrendStats: ['avg', 'p(95)', 'max'],
    scenarios: {
        submit: {
            executor: 'constant-arrival-rate',
            duration: '30s',
            rate,
            timeUnit: '1s',
            preAllocatedVUs: 6,
            maxVUs: 12,
        },
    },
    thresholds: {
        checks: ['rate==1'],
        dropped_iterations: ['count==0'],
    },
};

const task = JSON.stringify({ target: { type: 'Simulate', durationMs: 1000 } });

export default function () {
    const response = http.post(`${baseUrl}/api/tasks`, task, {
        headers: { 'Content-Type': 'application/json' },
        timeout: '5s',
    });
    check(response, { 'task accepted with 201': (result) => result.status === 201 });
}
