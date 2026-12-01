// Minimal consumer with manual acks and prefetch.
//
//   node examples/receive.js                 → consume from "hello"
//   node examples/receive.js tasks 2000      → consume "tasks", pretending each message takes 2 s
//
// Press Ctrl+C to stop. Unacked messages go back to the queue.
import amqp from 'amqplib';

const [queue = 'hello', delay = '0'] = process.argv.slice(2);
const url = process.env.RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5672';

const conn = await amqp.connect(url);
const ch = await conn.createChannel();
await ch.assertQueue(queue, { durable: true });
await ch.prefetch(1); // at most 1 unacked message at a time → fair dispatch between workers

console.log(` [*] Waiting for messages in "${queue}". Ctrl+C to exit.`);
await ch.consume(queue, async (msg) => {
  const body = msg.content.toString();
  console.log(` [x] Received ${JSON.stringify(body)}${msg.fields.redelivered ? ' (redelivered)' : ''}`);
  await new Promise((r) => setTimeout(r, Number(delay)));
  ch.ack(msg);
  console.log('     done, acked');
});

process.on('SIGINT', async () => {
  await conn.close();
  process.exit(0);
});
