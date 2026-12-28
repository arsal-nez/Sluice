/**
 * Sample Node/TypeScript consumer for Sluice (FR9).
 *
 * Subscribes (by regex) to the gateway's main per-resource topics and logs each
 * event as structured JSON — the polyglot counterpart to the Python consumer.
 *
 * Env:
 *   KAFKA_BOOTSTRAP  broker list (default localhost:29092; kafka:9092 in compose)
 *   GROUP_ID         consumer group (default sample-node-consumer)
 */
import { Kafka, logLevel } from "kafkajs";

const brokers = (process.env.KAFKA_BOOTSTRAP ?? "localhost:29092").split(",");
const groupId = process.env.GROUP_ID ?? "sample-node-consumer";

// Main per-resource topics only (excludes *.retry.* and *.DLQ).
const TOPIC_PATTERN = /^(webex|meraki)\.[a-z0-9_]+$/;

const kafka = new Kafka({ clientId: "sample-node-consumer", brokers, logLevel: logLevel.NOTHING });
const consumer = kafka.consumer({ groupId });

async function main(): Promise<void> {
  await consumer.connect();
  await consumer.subscribe({ topics: [TOPIC_PATTERN], fromBeginning: true });
  console.log(`[node] subscribed brokers=${brokers.join(",")} group=${groupId}`);

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      let env: Record<string, any> = {};
      try {
        env = JSON.parse(message.value?.toString() ?? "{}");
      } catch {
        /* leave env empty on unparseable payloads */
      }
      console.log(
        JSON.stringify({
          consumer: "node",
          topic,
          partition,
          offset: message.offset,
          key: message.key?.toString() ?? null,
          resource: env.resource ?? env.alertType ?? null,
          event: env.event ?? null,
          resourceId: env.data?.id ?? env.alertId ?? null,
        }),
      );
    },
  });
}

const shutdown = async () => {
  try {
    await consumer.disconnect();
  } finally {
    process.exit(0);
  }
};
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

main().catch((e) => {
  console.error("[node] fatal", e);
  process.exit(1);
});
