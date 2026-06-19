import http from 'k6/http';
import { check, sleep } from 'k6';
import { SharedArray } from 'k6/data';

// Configuration
const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const TOTAL_EVENTS = __ENV.TOTAL_EVENTS || '20000';
const DUPLICATE_PROBABILITY = parseFloat(__ENV.DUPLICATE_PROBABILITY || '0.3');

// Generate unique event IDs
const eventIds = new SharedArray('event IDs', function () {
    const ids = [];
    for (let i = 0; i < parseInt(TOTAL_EVENTS); i++) {
        ids.push(`event-${i}`);
    }
    return ids;
});

const topics = ['user_activity', 'system_logs', 'api_calls', 'errors', 'metrics'];
const sources = ['service_a', 'service_b', 'service_c', 'gateway'];

export const options = {
    stages: [
        { duration: '30s', target: 10 },   // Ramp up to 10 users
        { duration: '1m', target: 50 },    // Ramp up to 50 users
        { duration: '2m', target: 100 },   // Ramp up to 100 users
        { duration: '2m', target: 100 },   // Stay at 100 users
        { duration: '1m', target: 50 },    // Ramp down to 50 users
        { duration: '30s', target: 0 },    // Ramp down to 0
    ],
    thresholds: {
        http_req_duration: ['p(95)<500'],  // 95% of requests should be below 500ms
        http_req_failed: ['rate<0.05'],   // Error rate should be less than 5%
    },
};

function generateEvent() {
    const topic = topics[Math.floor(Math.random() * topics.length)];
    const source = sources[Math.floor(Math.random() * sources.length)];
    
    // Decide if this should be a duplicate
    let eventId;
    if (Math.random() < DUPLICATE_PROBABILITY) {
        eventId = 'duplicate-event-123';  // Fixed ID for duplicates
    } else {
        eventId = eventIds[Math.floor(Math.random() * eventIds.length)];
    }
    
    return {
        topic: topic,
        event_id: eventId,
        timestamp: new Date().toISOString(),
        source: source,
        payload: {
            message: `Load test event from ${source}`,
            value: Math.floor(Math.random() * 100),
            metadata: {
                region: ['us-east', 'us-west', 'eu-west'][Math.floor(Math.random() * 3)],
                version: '1.0.0'
            }
        }
    };
}

export default function () {
    const event = generateEvent();
    
    // Test single event publish
    const publishRes = http.post(
        `${BASE_URL}/publish`,
        JSON.stringify(event),
        {
            headers: { 'Content-Type': 'application/json' },
        }
    );
    
    check(publishRes, {
        'publish status is 200': (r) => r.status === 200,
        'publish response has status': (r) => r.json('status') !== undefined,
        'publish response has event_id': (r) => r.json('event_id') === event.event_id,
    });
    
    // Occasionally test batch endpoint
    if (__VU % 5 === 0) {
        const batchEvents = [generateEvent(), generateEvent(), generateEvent()];
        const batchRes = http.post(
            `${BASE_URL}/publish/batch`,
            JSON.stringify({ events: batchEvents }),
            {
                headers: { 'Content-Type': 'application/json' },
            }
        );
        
        check(batchRes, {
            'batch status is 200': (r) => r.status === 200,
            'batch has results': (r) => r.json('results') !== undefined,
        });
    }
    
    // Occasionally test stats endpoint
    if (__VU % 10 === 0) {
        const statsRes = http.get(`${BASE_URL}/stats`);
        check(statsRes, {
            'stats status is 200': (r) => r.status === 200,
            'stats has received': (r) => r.json('received') !== undefined,
            'stats has unique_processed': (r) => r.json('unique_processed') !== undefined,
            'stats has duplicate_dropped': (r) => r.json('duplicate_dropped') !== undefined,
        });
    }
    
    sleep(Math.random() * 2); // Random sleep between 0-2 seconds
}

export function handleSummary(data) {
    return {
        'stdout': JSON.stringify(data, null, 2),
        'summary.json': JSON.stringify(data, null, 2),
    };
}
