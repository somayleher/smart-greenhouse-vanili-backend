require("dotenv").config();

const amqp = require("amqplib");

const COMMAND_QUEUE = process.env.COMMAND_QUEUE;
const STATUS_QUEUE = process.env.STATUS_QUEUE;

async function connectRabbitMQ() {
  return amqp.connect({
    protocol: "amqp",
    hostname: process.env.RABBITMQ_HOST,
    port: Number(process.env.RABBITMQ_PORT),
    username: process.env.RABBITMQ_USER,
    password: process.env.RABBITMQ_PASS,
    vhost: process.env.RABBITMQ_VHOST,
  });
}

async function startMistDevice() {
  const connection = await connectRabbitMQ();
  const channel = await connection.createChannel();

  await channel.assertQueue(COMMAND_QUEUE, { durable: true });
  await channel.assertQueue(STATUS_QUEUE, { durable: true });

  channel.prefetch(1);

  console.log("Mist Device Simulator jalan...");
  console.log(`Menunggu command dari: ${COMMAND_QUEUE}`);

  channel.consume(COMMAND_QUEUE, async (msg) => {
    if (!msg) return;

    try {
      const command = JSON.parse(msg.content.toString());

      console.log("\nCommand diterima:");
      console.log(command);

      let deviceStatus = "OFF";

      if (command.action === "MIST_ON") {
        deviceStatus = "ON";
        console.log(`💧 MIST MAKER NYALA selama ${command.duration_seconds} detik`);
        console.log(`Alasan AI: ${command.reason}`);
      } else {
        deviceStatus = "OFF";
        console.log("✅ MIST MAKER MATI");
        console.log(`Alasan AI: ${command.reason}`);
      }

      if (command.validation_notes && command.validation_notes.length > 0) {
        console.log("Catatan safety layer:");
        command.validation_notes.forEach((note) => console.log(`- ${note}`));
      }

      const status = {
        message_type: "DEVICE_STATUS",
        command_id: command.command_id,
        greenhouse_id: command.greenhouse_id,
        device_id: command.target_device_id,
        action_received: command.action,
        device_status: deviceStatus,
        execution_status: "SUCCESS",
        executed_duration_seconds: command.duration_seconds,
        executed_at: new Date().toISOString(),
      };

      channel.sendToQueue(
        STATUS_QUEUE,
        Buffer.from(JSON.stringify(status)),
        {
          persistent: true,
          contentType: "application/json",
        }
      );

      console.log("Status alat dikirim ke RabbitMQ:");
      console.log(status);
      console.log("-".repeat(80));

      channel.ack(msg);
    } catch (error) {
      console.error("Mist device error:", error.message);
      channel.nack(msg, false, false);
    }
  });
}

startMistDevice().catch((error) => {
  console.error("Mist device fatal error:", error.message);
});