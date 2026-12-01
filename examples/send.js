// Minimal producer — the smallest useful amqplib program.
//
//   node examples/send.js                         → sends "Hello World!" to queue "hello"
//   node examples/send.js tasks "do the dishes"   → sends to queue "tasks"
//   node examples/send.js topic_logs "disk full" kern.critical   → publish to an exchange with a routing key
//
// RABBITMQ_URL defaults to amqp://guest:guest@localhost:5672
import amqp from 'amqplib';

const [target = 'hello', body = 'Hello World!', routingKey] = process.argv.slice(2);
const url = process.env.RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5672';

const conn = await amqp.connect(url);
const ch = await conn.createConfirmChannel(); // confirm channel = broker acks each publish

if (routingKey === undefined) {
  // No routing key given → treat `target` as a queue name and use the default exchange.
  await ch.assertQueue(target, { durable: true });
  ch.sendToQueue(target, Buffer.from(body), { persistent: true });
  console.log(` [x] Sent ${JSON.stringify(body)} to queue "${target}"`);
} else {
  // Routing key given → `target` is an exchange (it must already exist).
  ch.publish(target, routingKey, Buffer.from(body), { persistent: true });
  console.log(` [x] Sent ${JSON.stringify(body)} to exchange "${target}" with key "${routingKey}"`);
}

await ch.waitForConfirms(); // wait until the broker has taken responsibility for the message
console.log(' [✓] Broker confirmed');
await conn.close();
