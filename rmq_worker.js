require("dotenv").config();

const amqp = require("amqplib");
const axios = require("axios");

const SENSOR_QUEUE = process.env.SENSOR_QUEUE;
const COMMAND_QUEUE = process.env.COMMAND_QUEUE;
const BACKEND_URL = process.env.BACKEND_URL;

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

function validateDecision(aiDecision, sensorData) {
  let action = aiDecision.action;
  let duration = Number(aiDecision.duration_seconds);
  const validationNotes = [];

  if (action !== "MIST_ON" && action !== "MIST_OFF") {
    action = "MIST_OFF";
    duration = 0;
    validationNotes.push("Action AI tidak valid, diubah ke MIST_OFF.");
  }

  if (Number.isNaN(duration) || duration < 0) {
    duration = 0;
    validationNotes.push("Durasi AI tidak valid, diubah ke 0.");
  }

  if (duration > 600) {
    duration = 600;
    validationNotes.push("Durasi AI terlalu lama, dibatasi maksimal 600 detik.");
  }

  if (action === "MIST_OFF") {
    duration = 0;
  }

  // Safety layer, bukan decision utama.
  // AI tetap yang mutusin, ini cuma pengaman alat fisik.
  if (Number(sensorData.humidity) >= 90 && action === "MIST_ON") {
    action = "MIST_OFF";
    duration = 0;
    validationNotes.push("Safety layer: kelembapan sangat tinggi, command MIST_ON diblokir.");
  }

  return {
    message_type: "MIST_COMMAND",
    command_id: `cmd_${Date.now()}`,
    greenhouse_id: sensorData.greenhouse_id,
    target_device_id: aiDecision.target_device_id || "mist_maker_01",
    source_sensor_id: sensorData.device_id,
    plant: sensorData.plant || "vanili",
    scenario: sensorData.scenario || "UNKNOWN",
    temperature: Number(sensorData.temperature),
    humidity: Number(sensorData.humidity),
    light_intensity: Number(sensorData.light_intensity || 0),
    action,
    duration_seconds: duration,
    reason: aiDecision.reason || "AI tidak memberikan alasan.",
    risk_level: aiDecision.risk_level || "UNKNOWN",
    decision_by: aiDecision.decision_by || "BACKEND_AI_AGENT",
    validation_status: validationNotes.length === 0 ? "VALID" : "ADJUSTED_BY_SAFETY_LAYER",
    validation_notes: validationNotes,
    decision_time: aiDecision.decision_time || new Date().toISOString(),
    command_time: new Date().toISOString(),
  };
}

async function startWorker() {
  const connection = await connectRabbitMQ();
  const channel = await connection.createChannel();

  await channel.assertQueue(SENSOR_QUEUE, { durable: true });
  await channel.assertQueue(COMMAND_QUEUE, { durable: true });

  channel.prefetch(1);

  console.log("RMQ Worker jalan...");
  console.log(`Consume sensor dari: ${SENSOR_QUEUE}`);
  console.log(`Kirim command ke: ${COMMAND_QUEUE}`);
  console.log(`Backend AI URL: ${BACKEND_URL}`);

  channel.consume(SENSOR_QUEUE, async (msg) => {
    if (!msg) return;

    try {
      const sensorData = JSON.parse(msg.content.toString());

      console.log("\nSensor data diterima dari RabbitMQ:");
      console.log(sensorData);

      const response = await axios.post(BACKEND_URL, sensorData, {
        timeout: 30000,
      });

      if (!response.data.success) {
        throw new Error("Backend AI gagal menghasilkan keputusan.");
      }

      const aiDecision = response.data.ai_decision;

      console.log("Keputusan AI dari backend:");
      console.log(aiDecision);

      const finalCommand = validateDecision(aiDecision, sensorData);

      channel.sendToQueue(
        COMMAND_QUEUE,
        Buffer.from(JSON.stringify(finalCommand)),
        {
          persistent: true,
          contentType: "application/json",
        }
      );

      console.log("Final command dikirim ke RabbitMQ:");
      console.log(finalCommand);
      console.log("-".repeat(80));

      channel.ack(msg);
    } catch (error) {
      console.error("Worker error:", error.message);
      channel.nack(msg, false, false);
    }
  });
}

startWorker().catch((error) => {
  console.error("RMQ Worker fatal error:", error.message);
});