
import { createServer } from 'node:http';
import { Kafka, logLevel } from 'kafkajs';

const PORT = Number(process.env.PORT || process.env.HEALTH_PORT || 3004);
const WORKER_KEY = process.env.WORKER_KEY || 'shoplite-local-fixture-worker';
const CATALOG_API_URL = process.env.CATALOG_API_URL || 'http://127.0.0.1:3003';
const ORDERS_API_URL = process.env.ORDERS_API_URL || 'http://127.0.0.1:3002';
const PROCESSING_DELAY_MS = Number(process.env.PROCESSING_DELAY_MS ?? 150);
const kafka = new Kafka({
  clientId: 'shoplite-fulfillment',
  brokers: (process.env.KAFKA_BROKERS || '127.0.0.1:9094').split(',').map((broker) => broker.trim()),
  logLevel: logLevel.WARN,
  retry: { retries: 5 },
});
const consumer = kafka.consumer({
  groupId: process.env.KAFKA_GROUP_ID || 'shoplite-fulfillment',
});
let ready = false;
let processed = 0;

const request = async (target, method, path, json) => {
  const response = await fetch(target + path, {
    method,
    headers: { 'Content-Type': 'application/json', 'X-ShopLite-Worker-Key': WORKER_KEY },
    body: json === undefined ? undefined : JSON.stringify(json),
    signal: AbortSignal.timeout(6000),
  });
  const body = await response.json();
  if (!response.ok && response.status !== 409) throw new Error(method + ' ' + path + ' returned ' + response.status);
  return { status: response.status, body };
};

const activity = (event, type, message, data = {}) => request(CATALOG_API_URL, 'POST', '/internal/activity', {
  eventId: event.eventId + ':' + type, orderId: event.orderId, userId: event.userId, type, message, data,
});

const reserve = (event) => request(CATALOG_API_URL, 'POST', '/internal/reservations', {
  orderId: event.orderId, userId: event.userId, items: event.items,
});

const release = (event) => request(CATALOG_API_URL, 'DELETE', '/internal/reservations/' + encodeURIComponent(event.orderId));

const fulfill = (event, status, reason) => request(ORDERS_API_URL, 'POST',
  '/internal/orders/' + encodeURIComponent(event.orderId) + '/fulfillment', { status, ...(reason ? { reason } : {}) });

async function handleCreated(event) {
  await activity(event, 'ORDER_RECEIVED', 'Order received by fulfillment');
  await new Promise((done) => setTimeout(done, PROCESSING_DELAY_MS));
  const reserved = await reserve(event);
  const status = reserved.status === 409 ? 'FAILED' : 'PROCESSED';
  const reason = status === 'FAILED' ? reserved.body?.error?.code || 'INSUFFICIENT_STOCK' : undefined;
  const result = await fulfill(event, status, reason);
  // Cancellation may have won after this event reached a different Kafka topic.
  if (result.body.status === 'CANCELLED') {
    if (status === 'PROCESSED') await release(event);
    return;
  }
  if (result.body.status !== status) return;
  await activity(event, status === 'PROCESSED' ? 'ORDER_PROCESSED' : 'ORDER_FAILED',
    status === 'PROCESSED' ? 'Order ready after stock reservation' : 'Order could not be fulfilled', reason ? { reason } : {});
}

async function handleCancelled(event) {
  await release(event);
  await activity(event, 'ORDER_CANCELLED', 'Order cancelled; any reservation released');
}

const reportStatus = createServer((req, res) => {
  if (req.method === 'GET' && req.url === '/health') {
    res.writeHead(ready ? 200 : 503, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: ready ? 'ok' : 'starting', service: 'jobs', processed }));
    return;
  }
  res.writeHead(404); res.end();
});
reportStatus.listen(PORT, process.env.BIND_HOST || '127.0.0.1');
consumer.on(consumer.events.CRASH, () => { ready = false; });
consumer.on(consumer.events.GROUP_JOIN, () => { ready = true; });

await consumer.connect();
await consumer.subscribe({ topic: 'order.created', fromBeginning: true });
await consumer.subscribe({ topic: 'order.cancelled', fromBeginning: true });
await consumer.run({
  eachMessage: async ({ topic, message }) => {
    const event = JSON.parse(message.value.toString('utf8'));
    if (event.type !== topic || !event.eventId || !event.orderId || !event.userId || !Array.isArray(event.items)) {
      console.warn('Ignoring invalid synthetic event envelope');
      return;
    }
    if (topic === 'order.created') await handleCreated(event);
    if (topic === 'order.cancelled') await handleCancelled(event);
    processed += 1;
  },
});

let closing = false;
async function shutdown() {
  if (closing) return;
  closing = true;
  ready = false;
  await consumer.disconnect();
  reportStatus.close();
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
