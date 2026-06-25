const path = require("path");
require("dotenv").config({ path: path.join(__dirname, "../.env") });

const express = require("express");
const amqp = require("amqplib");
const cors = require("cors");

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3000;

const SENSOR_QUEUE = process.env.SENSOR_QUEUE || "sensor_queue";
const COMMAND_QUEUE = process.env.COMMAND_QUEUE || "command_queue";

const ACTUATOR_NODE_ID =
  process.env.ACTUATOR_NODE_ID || "AKTUATOR_VANILI_01";

const RABBITMQ_CONFIG = {
  protocol: "amqp",
  hostname: process.env.RABBITMQ_HOST,
  port: Number(process.env.RABBITMQ_PORT || 5672),
  username: process.env.RABBITMQ_USER,
  password: process.env.RABBITMQ_PASS,
  vhost: process.env.RABBITMQ_VHOST || "/",
};

let channel;

// command terakhir yang nanti diambil ESP32 relay
let latestCommand = {
  node_id: ACTUATOR_NODE_ID,
  command: "OFF",
  duration_seconds: 0,
  reason: "Belum ada perintah",
  timestamp: new Date().toISOString(),
};

// konfigurasi rule awal
const CONFIG = {
  maxTemperature: Number(process.env.MAX_TEMPERATURE || 30),
  minHumidity: Number(process.env.MIN_HUMIDITY || 70),
  emergencyTemperature: Number(process.env.EMERGENCY_TEMPERATURE || 35),
  emergencyHumidity: Number(process.env.EMERGENCY_HUMIDITY || 45),
  sprayDurationSeconds: Number(process.env.SPRAY_DURATION_SECONDS || 10),
  cooldownSeconds: Number(process.env.COOLDOWN_SECONDS || 60),
};

let lastSprayTime = 0;

async function connectRabbitMQ() {
  const connection = await amqp.connect(RABBITMQ_CONFIG);
  channel = await connection.createChannel();

  await channel.assertQueue(SENSOR_QUEUE, { durable: true });
  await channel.assertQueue(COMMAND_QUEUE, { durable: true });

  console.log("RabbitMQ connected");
  console.log("Host:", process.env.RABBITMQ_HOST);
  console.log("Port:", process.env.RABBITMQ_PORT || 5672);
  console.log("VHost:", process.env.RABBITMQ_VHOST || "/");

  consumeSensorQueue();
}

function publishCommand(commandData) {
  latestCommand = commandData;

  channel.sendToQueue(
    COMMAND_QUEUE,
    Buffer.from(JSON.stringify(commandData)),
    { persistent: true }
  );

  console.log("Command dikirim:", commandData);
}

function processSensorData(data) {
  const suhu = Number(data.temperature);
  const kelembapan = Number(data.humidity);

  if (isNaN(suhu) || isNaN(kelembapan)) {
    console.log("Data sensor tidak valid:", data);
    return;
  }

  console.log("--------------------------------");
  console.log("Data sensor diterima");
  console.log("Node:", data.node_id);
  console.log("Suhu:", suhu, "°C");
  console.log("Kelembapan:", kelembapan, "%");

  const now = Date.now();
  const cooldownMs = CONFIG.cooldownSeconds * 1000;
  const isCooldown = now - lastSprayTime < cooldownMs;

  let shouldTurnOn = false;
  let reason = "Kondisi normal";

  if (
    suhu >= CONFIG.emergencyTemperature ||
    kelembapan <= CONFIG.emergencyHumidity
  ) {
    shouldTurnOn = true;
    reason = "Kondisi darurat: suhu sangat tinggi atau kelembapan sangat rendah";
  } else if (
    (suhu >= CONFIG.maxTemperature || kelembapan <= CONFIG.minHumidity) &&
    !isCooldown
  ) {
    shouldTurnOn = true;
    reason = "Suhu tinggi atau kelembapan rendah";
  }

  if (shouldTurnOn) {
    lastSprayTime = now;

    publishCommand({
      node_id: ACTUATOR_NODE_ID,
      command: "ON",
      duration_seconds: CONFIG.sprayDurationSeconds,
      reason,
      temperature: suhu,
      humidity: kelembapan,
      timestamp: new Date().toISOString(),
    });
  } else {
    publishCommand({
      node_id: ACTUATOR_NODE_ID,
      command: "OFF",
      duration_seconds: 0,
      reason: isCooldown
        ? "Cooldown aktif, mist maker ditahan"
        : "Kondisi normal",
      temperature: suhu,
      humidity: kelembapan,
      timestamp: new Date().toISOString(),
    });
  }
}

function consumeSensorQueue() {
  channel.consume(SENSOR_QUEUE, (msg) => {
    if (msg !== null) {
      try {
        const data = JSON.parse(msg.content.toString());
        processSensorData(data);
        channel.ack(msg);
      } catch (error) {
        console.error("Gagal memproses data sensor:", error.message);
        channel.nack(msg, false, false);
      }
    }
  });

  console.log("Menunggu data dari:", SENSOR_QUEUE);
}

app.get("/", (req, res) => {
  res.json({
    status: "success",
    message: "Smart Greenhouse Server Running",
  });
});

app.get("/api/status", (req, res) => {
  res.json({
    status: "success",
    rabbitmq_connected: !!channel,
    sensor_queue: SENSOR_QUEUE,
    command_queue: COMMAND_QUEUE,
    latest_command: latestCommand,
    config: CONFIG,
  });
});

// endpoint untuk ESP32 sensor DHT22
app.post("/api/sensor", async (req, res) => {
  try {
    if (!channel) {
      return res.status(500).json({
        status: "error",
        message: "RabbitMQ belum terhubung",
      });
    }

    const data = {
      node_id: req.body.node_id || "SENSOR_VANILI_01",
      temperature: req.body.temperature,
      humidity: req.body.humidity,
      timestamp: new Date().toISOString(),
    };

    if (
      data.temperature === undefined ||
      data.humidity === undefined
    ) {
      return res.status(400).json({
        status: "error",
        message: "temperature dan humidity wajib dikirim",
      });
    }

    channel.sendToQueue(
      SENSOR_QUEUE,
      Buffer.from(JSON.stringify(data)),
      { persistent: true }
    );

    res.json({
      status: "success",
      message: "Data sensor diterima server",
      data,
    });
  } catch (error) {
    res.status(500).json({
      status: "error",
      message: error.message,
    });
  }
});

// endpoint untuk ESP32 relay ambil command
app.get("/api/command/:nodeId", (req, res) => {
  const nodeId = req.params.nodeId;

  if (nodeId !== ACTUATOR_NODE_ID) {
    return res.json({
      node_id: nodeId,
      command: "OFF",
      duration_seconds: 0,
      reason: "Node aktuator tidak dikenali",
      timestamp: new Date().toISOString(),
    });
  }

  res.json(latestCommand);
});

connectRabbitMQ()
  .then(() => {
    app.listen(PORT, "0.0.0.0", () => {
      console.log(`Server running on http://localhost:${PORT}`);
    });
  })
  .catch((error) => {
    console.error("Gagal konek RabbitMQ:", error.message);
    console.error("Cek host, port 5672, username, password, dan vhost.");
  });