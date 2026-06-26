const path = require("path");
require("dotenv").config({ path: path.join(__dirname, "../.env") });

const express = require("express");
const amqp = require("amqplib");
const cors = require("cors");
const mongoose = require("mongoose");

const app = express();

app.use(cors());
app.use(express.json());

const PORT = Number(process.env.PORT || 3000);
const MONGODB_URI =
  process.env.MONGODB_URI ||
  "mongodb://127.0.0.1:27017/smart_greenhouse";

const SENSOR_QUEUE = process.env.SENSOR_QUEUE || "sensor_queue";
const COMMAND_QUEUE = process.env.COMMAND_QUEUE || "command_queue";

const AI_ANALYSIS_QUEUE =
  process.env.AI_ANALYSIS_QUEUE || "ai_analysis_queue";

const AI_RESULT_QUEUE =
  process.env.AI_RESULT_QUEUE || "ai_result_queue";

const ACTUATOR_NODE_ID =
  process.env.ACTUATOR_NODE_ID || "AKTUATOR_VANILI_01";

const AI_ENABLED =
  String(process.env.AI_ENABLED || "false").toLowerCase() === "true";

const CONFIG = {
  maxTemperature: Number(process.env.MAX_TEMPERATURE || 30),
  minHumidity: Number(process.env.MIN_HUMIDITY || 70),
  maxHumidityForMist: Number(process.env.MAX_HUMIDITY_FOR_MIST || 85),

  emergencyTemperature: Number(process.env.EMERGENCY_TEMPERATURE || 35),
  emergencyHumidity: Number(process.env.EMERGENCY_HUMIDITY || 45),

  sprayDurationSeconds: Number(process.env.SPRAY_DURATION_SECONDS || 15),
  cooldownSeconds: Number(process.env.COOLDOWN_SECONDS || 60),

  movingAverageWindow: Number(process.env.MOVING_AVERAGE_WINDOW || 5),
};

const SENSOR_HISTORY_LIMIT = Number(
  process.env.SENSOR_HISTORY_LIMIT || 120
);

const PUMP_COMMAND_HISTORY_LIMIT = Number(
  process.env.PUMP_COMMAND_HISTORY_LIMIT || 50
);

const AI_ANALYSIS_INTERVAL_SECONDS = Number(
  process.env.AI_ANALYSIS_INTERVAL_SECONDS || 60
);

const AI_URGENT_ANALYSIS_INTERVAL_SECONDS = Number(
  process.env.AI_URGENT_ANALYSIS_INTERVAL_SECONDS || 15
);

const AI_MIN_HISTORY = Number(process.env.AI_MIN_HISTORY || 12);

const RABBITMQ_CONFIG = {
  protocol: "amqp",
  hostname: process.env.RABBITMQ_HOST,
  port: Number(process.env.RABBITMQ_PORT || 5672),
  username: process.env.RABBITMQ_USER,
  password: process.env.RABBITMQ_PASS,
  vhost: process.env.RABBITMQ_VHOST || "/",
};

let connection = null;
let channel = null;

let sensorBuffer = [];
let sensorHistory = [];
let pumpCommandHistory = [];

let previousPumpCommand = "OFF";

let mistActiveUntil = 0;
let cooldownUntil = 0;
let lastAiAnalysisTime = 0;

let latestSensorRaw = null;
let latestSensorAverage = null;
let latestAiDecision = null;

let latestCommand = {
  node_id: ACTUATOR_NODE_ID,
  command: "OFF",
  duration_seconds: 0,
  reason: "Belum ada perintah",
  source: "SYSTEM",
  timestamp: new Date().toISOString(),
};
const sensorReadingSchema = new mongoose.Schema(
  {
    node_id: {
      type: String,
      required: true,
      default: "SENSOR_VANILI_01",
    },
    raw_temperature: {
      type: Number,
      required: true,
    },
    raw_humidity: {
      type: Number,
      required: true,
    },
    avg_temperature: {
      type: Number,
      required: true,
    },
    avg_humidity: {
      type: Number,
      required: true,
    },
    sample_count: {
      type: Number,
      default: 1,
    },
  },
  {
    timestamps: true,
    collection: "sensor_readings",
  }
);

const actuatorCommandSchema = new mongoose.Schema(
  {
    node_id: {
      type: String,
      required: true,
      default: ACTUATOR_NODE_ID,
    },
    command: {
      type: String,
      required: true,
    },
    duration_seconds: {
      type: Number,
      default: 0,
    },
    reason: {
      type: String,
      default: "-",
    },
    source: {
      type: String,
      default: "SYSTEM",
    },
    raw_temperature: Number,
    raw_humidity: Number,
    avg_temperature: Number,
    avg_humidity: Number,
  },
  {
    timestamps: true,
    collection: "actuator_commands",
  }
);

const aiResultSchema = new mongoose.Schema(
  {
    request_id: String,
    command: String,
    status: String,
    reason: String,
    recommended_action: String,

    recommendation: {
      min_humidity: Number,
      max_humidity_for_mist: Number,
      spray_duration_seconds: Number,
      cooldown_seconds: Number,
    },

    confidence: Number,
    model: String,
  },
  {
    timestamps: true,
    collection: "ai_results",
  }
);

const SensorReading = mongoose.model(
  "SensorReading",
  sensorReadingSchema
);

const ActuatorCommand = mongoose.model(
  "ActuatorCommand",
  actuatorCommandSchema
);

const AiResult = mongoose.model(
  "AiResult",
  aiResultSchema
);

async function connectMongoDB() {
  await mongoose.connect(MONGODB_URI, {
    serverSelectionTimeoutMS: 5000,
  });

  console.log("MongoDB connected");
  console.log("MongoDB database:", mongoose.connection.name);

  mongoose.connection.on("error", (error) => {
    console.error("MongoDB error:", error.message);
  });

  mongoose.connection.on("disconnected", () => {
    console.error("MongoDB disconnected");
  });
}

async function saveSensorToMongo(rawData, averageData) {
  try {
    await SensorReading.create({
      node_id: rawData.node_id,
      raw_temperature: rawData.temperature,
      raw_humidity: rawData.humidity,
      avg_temperature: averageData.temperature,
      avg_humidity: averageData.humidity,
      sample_count: averageData.sample_count,
    });
  } catch (error) {
    console.error("Gagal simpan sensor ke MongoDB:", error.message);
  }
}

async function saveCommandToMongo(commandData) {
  try {
    await ActuatorCommand.create({
      node_id: commandData.node_id,
      command: commandData.command,
      duration_seconds: commandData.duration_seconds,
      reason: commandData.reason,
      source: commandData.source,
      raw_temperature: commandData.raw_temperature,
      raw_humidity: commandData.raw_humidity,
      avg_temperature: commandData.avg_temperature,
      avg_humidity: commandData.avg_humidity,
    });
  } catch (error) {
    console.error("Gagal simpan command ke MongoDB:", error.message);
  }
}

async function saveAiResultToMongo(aiData) {
  try {
    await AiResult.create({
      request_id: aiData.request_id,
      command: aiData.command,
      status: aiData.status,
      reason: aiData.reason,
      recommended_action: aiData.recommended_action,
      recommendation: aiData.recommendation,
      confidence: aiData.confidence,
      model: aiData.model,
    });
  } catch (error) {
    console.error("Gagal simpan hasil AI ke MongoDB:", error.message);
  }
}

function roundNumber(value) {
  return Number(Number(value).toFixed(2));
}

function getRemainingSeconds(endTime) {
  return Math.max(0, Math.ceil((endTime - Date.now()) / 1000));
}

function isMistActive() {
  return Date.now() < mistActiveUntil;
}

function isCooldownActive() {
  return Date.now() >= mistActiveUntil && Date.now() < cooldownUntil;
}

function getCurrentCommand() {
  if (isMistActive()) {
    return {
      ...latestCommand,
      command: "ON",
      duration_seconds: getRemainingSeconds(mistActiveUntil),
      timestamp: new Date().toISOString(),
    };
  }

  if (isCooldownActive()) {
    return {
      node_id: ACTUATOR_NODE_ID,
      command: "OFF",
      duration_seconds: 0,
      reason: "Cooldown aktif, mist maker ditahan",
      source: "SYSTEM_COOLDOWN",
      cooldown_remaining_seconds: getRemainingSeconds(cooldownUntil),
      timestamp: new Date().toISOString(),
    };
  }

  if (latestCommand.command === "ON") {
    return {
      node_id: ACTUATOR_NODE_ID,
      command: "OFF",
      duration_seconds: 0,
      reason: "Durasi pengabutan selesai",
      source: "SYSTEM_DURATION_FINISHED",
      timestamp: new Date().toISOString(),
    };
  }

  return {
    ...latestCommand,
    timestamp: new Date().toISOString(),
  };
}

function addSensorToBuffer(temperature, humidity) {
  sensorBuffer.push({
    temperature,
    humidity,
    timestamp: new Date().toISOString(),
  });

  if (sensorBuffer.length > CONFIG.movingAverageWindow) {
    sensorBuffer.shift();
  }

  const totals = sensorBuffer.reduce(
    (accumulator, item) => {
      accumulator.temperature += item.temperature;
      accumulator.humidity += item.humidity;
      return accumulator;
    },
    {
      temperature: 0,
      humidity: 0,
    }
  );

  const average = {
    temperature: roundNumber(
      totals.temperature / sensorBuffer.length
    ),
    humidity: roundNumber(
      totals.humidity / sensorBuffer.length
    ),
    sample_count: sensorBuffer.length,
    timestamp: new Date().toISOString(),
  };

  latestSensorAverage = average;

  return average;
}

function saveSensorHistory(rawData, averageData) {
  sensorHistory.push({
    node_id: rawData.node_id,
    raw_temperature: rawData.temperature,
    raw_humidity: rawData.humidity,
    avg_temperature: averageData.temperature,
    avg_humidity: averageData.humidity,
    timestamp: rawData.timestamp,
  });

  if (sensorHistory.length > SENSOR_HISTORY_LIMIT) {
    sensorHistory.shift();
  }
}

function savePumpCommandHistory(commandData) {
  const currentCommand = String(
    commandData.command || "OFF"
  ).toUpperCase();

  if (currentCommand === previousPumpCommand) {
    return;
  }

  pumpCommandHistory.push({
    command: currentCommand,
    duration_seconds: Number(commandData.duration_seconds || 0),
    source: commandData.source || "SYSTEM",
    reason: commandData.reason || "-",
    raw_temperature: commandData.raw_temperature ?? null,
    raw_humidity: commandData.raw_humidity ?? null,
    avg_temperature: commandData.avg_temperature ?? null,
    avg_humidity: commandData.avg_humidity ?? null,
    timestamp: commandData.timestamp || new Date().toISOString(),
  });

  if (pumpCommandHistory.length > PUMP_COMMAND_HISTORY_LIMIT) {
    pumpCommandHistory.shift();
  }

  previousPumpCommand = currentCommand;
}

function publishCommand(commandData) {
  const safeCommand = {
    node_id: ACTUATOR_NODE_ID,
    command: String(commandData.command || "OFF").toUpperCase(),
    duration_seconds: Number(commandData.duration_seconds || 0),
    reason: commandData.reason || "Tidak ada alasan",
    source: commandData.source || "SYSTEM",
    raw_temperature: commandData.raw_temperature ?? null,
    raw_humidity: commandData.raw_humidity ?? null,
    avg_temperature: commandData.avg_temperature ?? null,
    avg_humidity: commandData.avg_humidity ?? null,
    timestamp: commandData.timestamp || new Date().toISOString(),
  };

  // Cek status sebelum previousPumpCommand diperbarui.
  const commandChanged =
    safeCommand.command !== previousPumpCommand;

  latestCommand = safeCommand;

  // Menyimpan perubahan command pada riwayat internal.
  savePumpCommandHistory(safeCommand);

  // Simpan ke MongoDB hanya saat ON/OFF berubah.
  if (commandChanged) {
    saveCommandToMongo(safeCommand);

    console.log(
      "Command actuator disimpan ke MongoDB:",
      safeCommand.command
    );
  }

  if (channel) {
    channel.sendToQueue(
      COMMAND_QUEUE,
      Buffer.from(JSON.stringify(safeCommand)),
      { persistent: true }
    );
  } else {
    console.error(
      "Command tidak dikirim ke RabbitMQ: RabbitMQ belum terhubung"
    );
  }

  console.log("Command diperbarui:", safeCommand);
}

function buildAiAnalysisPayload(trigger) {
  return {
    type: "GREENHOUSE_ANALYSIS_REQUEST",
    request_id: `AI_${Date.now()}`,
    trigger,
    node_id: latestSensorRaw?.node_id || "SENSOR_VANILI_01",
    timestamp: new Date().toISOString(),

    latest_sensor_raw: latestSensorRaw,
    latest_sensor_average: latestSensorAverage,
    latest_command: getCurrentCommand(),

    control_config: {
      max_temperature: CONFIG.maxTemperature,
      min_humidity: CONFIG.minHumidity,
      max_humidity_for_mist: CONFIG.maxHumidityForMist,
      emergency_temperature: CONFIG.emergencyTemperature,
      emergency_humidity: CONFIG.emergencyHumidity,
      spray_duration_seconds: CONFIG.sprayDurationSeconds,
      cooldown_seconds: CONFIG.cooldownSeconds,
    },

    sensor_history: sensorHistory,
    pump_command_history: pumpCommandHistory,
  };
}

function maybeQueueAiAnalysis(trigger, urgent = false) {
  if (!AI_ENABLED) {
    return;
  }

  if (!channel) {
    console.log("AI tidak dijalankan: RabbitMQ belum terhubung");
    return;
  }

  if (sensorHistory.length < AI_MIN_HISTORY) {
    console.log(
      `AI menunggu history minimal ${AI_MIN_HISTORY} data. Saat ini: ${sensorHistory.length}`
    );
    return;
  }

  const now = Date.now();

  const intervalSeconds = urgent
    ? AI_URGENT_ANALYSIS_INTERVAL_SECONDS
    : AI_ANALYSIS_INTERVAL_SECONDS;

  const intervalMs = intervalSeconds * 1000;

  if (now - lastAiAnalysisTime < intervalMs) {
    return;
  }

  try {
    const aiPayload = buildAiAnalysisPayload(trigger);

    channel.sendToQueue(
      AI_ANALYSIS_QUEUE,
      Buffer.from(JSON.stringify(aiPayload)),
      { persistent: true }
    );

    lastAiAnalysisTime = now;

    console.log(
      `Data dikirim ke ${AI_ANALYSIS_QUEUE}. Trigger: ${trigger}`
    );
  } catch (error) {
    console.error(
      "Gagal mengirim data ke AI queue:",
      error.message
    );
  }
}

function startMistCycle(basePayload, source, reason) {
  const now = Date.now();

  mistActiveUntil =
    now + CONFIG.sprayDurationSeconds * 1000;

  cooldownUntil =
    mistActiveUntil + CONFIG.cooldownSeconds * 1000;

  publishCommand({
    command: "ON",
    duration_seconds: CONFIG.sprayDurationSeconds,
    reason,
    source,
    ...basePayload,
  });
}

function processSensorData(data) {
  const rawTemperature = Number(data.temperature);
  const rawHumidity = Number(data.humidity);

  if (
    !Number.isFinite(rawTemperature) ||
    !Number.isFinite(rawHumidity)
  ) {
    console.log("Data sensor tidak valid:", data);
    return;
  }

  latestSensorRaw = {
    node_id: data.node_id || "SENSOR_VANILI_01",
    temperature: rawTemperature,
    humidity: rawHumidity,
    timestamp: data.timestamp || new Date().toISOString(),
  };

  const average = addSensorToBuffer(
    rawTemperature,
    rawHumidity
  );

  saveSensorHistory(latestSensorRaw, average);

  saveSensorToMongo(latestSensorRaw, average);

  console.log("--------------------------------");
  console.log("Data sensor diterima");
  console.log("Node:", latestSensorRaw.node_id);
  console.log("Suhu raw:", rawTemperature, "°C");
  console.log("Kelembapan raw:", rawHumidity, "%");
  console.log("Suhu rata-rata:", average.temperature, "°C");
  console.log("Kelembapan rata-rata:", average.humidity, "%");
  console.log("History sensor:", sensorHistory.length, "data");

  const humidityTooHigh =
    rawHumidity >= CONFIG.maxHumidityForMist ||
    average.humidity >= CONFIG.maxHumidityForMist;

  const emergencyCondition =
    rawHumidity <= CONFIG.emergencyHumidity ||
    (rawTemperature >= CONFIG.emergencyTemperature &&
      !humidityTooHigh);

  const needSpray =
    average.humidity <= CONFIG.minHumidity ||
    (average.temperature >= CONFIG.maxTemperature &&
      !humidityTooHigh);

  const basePayload = {
    raw_temperature: rawTemperature,
    raw_humidity: rawHumidity,
    avg_temperature: average.temperature,
    avg_humidity: average.humidity,
  };

  if (humidityTooHigh || emergencyCondition) {
    maybeQueueAiAnalysis("ANOMALY_OR_EMERGENCY", true);
  } else {
    maybeQueueAiAnalysis("PERIODIC_ANALYSIS");
  }

  // Prioritas 1: kelembapan tinggi mematikan mist maker.
  if (humidityTooHigh) {
    mistActiveUntil = 0;
    cooldownUntil = 0;

    publishCommand({
      command: "OFF",
      duration_seconds: 0,
      reason:
        "Kelembapan sudah tinggi, mist maker ditahan. Disarankan ventilasi atau kipas.",
      source: "RULE_HUMIDITY_SAFETY",
      ...basePayload,
    });

    return;
  }

  // Bila mist maker sedang aktif, pertahankan ON sampai waktu selesai.
  if (isMistActive()) {
    publishCommand({
      command: "ON",
      duration_seconds: getRemainingSeconds(mistActiveUntil),
      reason: "Mist maker sedang aktif sesuai durasi",
      source: "SYSTEM_ACTIVE_DURATION",
      ...basePayload,
    });

    return;
  }

  // Emergency boleh melewati cooldown.
  if (emergencyCondition) {
    startMistCycle(
      basePayload,
      "RULE_EMERGENCY",
      "Emergency override: suhu ekstrem atau kelembapan sangat rendah"
    );

    return;
  }

  // Kondisi normal hanya bisa menyalakan mist maker kalau cooldown selesai.
  if (needSpray && !isCooldownActive()) {
    startMistCycle(
      basePayload,
      "RULE_BASED",
      "Rule-based: suhu tinggi atau kelembapan rendah berdasarkan moving average"
    );

    return;
  }

  publishCommand({
    command: "OFF",
    duration_seconds: 0,
    reason: isCooldownActive()
      ? "Cooldown aktif, mist maker ditahan"
      : "Kondisi normal berdasarkan moving average",
    source: "RULE_BASED",
    ...basePayload,
  });
}

function consumeSensorQueue() {
  channel.consume(SENSOR_QUEUE, (message) => {
    if (!message) {
      return;
    }

    try {
      const sensorData = JSON.parse(
        message.content.toString()
      );

      processSensorData(sensorData);

      channel.ack(message);
    } catch (error) {
      console.error(
        "Gagal memproses sensor queue:",
        error.message
      );

      channel.nack(message, false, false);
    }
  });

  console.log("Menunggu data dari:", SENSOR_QUEUE);
}

function consumeCommandQueue() {
  channel.consume(COMMAND_QUEUE, (message) => {
    if (!message) {
      return;
    }

    try {
      const commandData = JSON.parse(
        message.content.toString()
      );

      latestCommand = commandData;
      savePumpCommandHistory(commandData);

      channel.ack(message);
    } catch (error) {
      console.error(
        "Gagal memproses command queue:",
        error.message
      );

      channel.nack(message, false, false);
    }
  });

  console.log("Menunggu command dari:", COMMAND_QUEUE);
}

function consumeAiResultQueue() {
  channel.consume(AI_RESULT_QUEUE, async (message) => {
    if (!message) {
      return;
    }

    try {
      console.log("Pesan AI diterima dari ai_result_queue");

      const aiResult = JSON.parse(
        message.content.toString()
      );

      latestAiDecision = {
        request_id: aiResult.request_id || null,

        command: String(
          aiResult.command ||
            aiResult.command_recommendation ||
            "OFF"
        ).toUpperCase(),

        status: aiResult.status || "ANALYZED",

        reason:
          aiResult.reason ||
          "AI tidak memberikan alasan analisis.",

        recommended_action:
          aiResult.recommended_action ||
          "Tidak ada rekomendasi tambahan.",

        confidence:
          aiResult.confidence !== undefined
            ? Number(aiResult.confidence)
            : null,

        recommendation: aiResult.recommendation || null,

        model:
          aiResult.model ||
          process.env.AI_MODEL ||
          null,

        timestamp:
          aiResult.timestamp ||
          new Date().toISOString(),
      };

      console.log("Hasil AI diterima:", latestAiDecision);

      await saveAiResultToMongo(latestAiDecision);

      console.log("Hasil AI berhasil disimpan ke MongoDB");

      channel.ack(message);
    } catch (error) {
      console.error(
        "Gagal memproses hasil AI dari queue:",
        error.message
      );

      channel.nack(message, false, false);
    }
  });

  console.log("Menunggu hasil AI dari:", AI_RESULT_QUEUE);
}

async function connectRabbitMQ() {
  connection = await amqp.connect(RABBITMQ_CONFIG);

  connection.on("error", (error) => {
    console.error(
      "RabbitMQ connection error:",
      error.message
    );
  });

  connection.on("close", () => {
    console.error("Koneksi RabbitMQ tertutup");
    channel = null;
  });

  channel = await connection.createChannel();

  await channel.assertQueue(SENSOR_QUEUE, {
    durable: true,
  });

  await channel.assertQueue(COMMAND_QUEUE, {
    durable: true,
  });

  await channel.assertQueue(AI_ANALYSIS_QUEUE, {
    durable: true,
  });

  await channel.assertQueue(AI_RESULT_QUEUE, {
    durable: true,
  });

  console.log("RabbitMQ connected");
  console.log("AI enabled:", AI_ENABLED);
  console.log("AI analysis queue:", AI_ANALYSIS_QUEUE);
  console.log("AI result queue:", AI_RESULT_QUEUE);

  consumeSensorQueue();
  consumeCommandQueue();
  consumeAiResultQueue();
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

    mongodb_connected: mongoose.connection.readyState === 1,

    config: CONFIG,

    latest_sensor_raw: latestSensorRaw,
    latest_sensor_average: latestSensorAverage,
    latest_command: getCurrentCommand(),
    latest_ai_decision: latestAiDecision,

    buffer_count: sensorBuffer.length,
    sensor_history_count: sensorHistory.length,
    pump_command_history_count: pumpCommandHistory.length,

    mist_active: isMistActive(),

    cooldown_active: isCooldownActive(),

    cooldown_remaining_seconds: isCooldownActive()
      ? getRemainingSeconds(cooldownUntil)
      : 0,

    ai: {
      enabled: AI_ENABLED,
      model: process.env.AI_MODEL || null,
      analysis_queue: AI_ANALYSIS_QUEUE,
      result_queue: AI_RESULT_QUEUE,
      min_history: AI_MIN_HISTORY,
      normal_interval_seconds:
        AI_ANALYSIS_INTERVAL_SECONDS,
      urgent_interval_seconds:
        AI_URGENT_ANALYSIS_INTERVAL_SECONDS,
    },
  });
});

app.get("/api/latest-sensor", (req, res) => {
  res.json({
    status: "success",
    raw: latestSensorRaw,
    average: latestSensorAverage,
    buffer_count: sensorBuffer.length,
  });
});

app.get("/api/latest-command", (req, res) => {
  res.json({
    status: "success",
    command: getCurrentCommand(),
  });
});

app.get("/api/ai/latest", (req, res) => {
  res.json({
    status: "success",
    ai_enabled: AI_ENABLED,
    latest_ai_decision: latestAiDecision,
  });
});

app.get("/api/history", async (req, res) => {
  try {
    const limit = Math.min(
      Math.max(Number(req.query.limit || 50), 1),
      200
    );

    const [sensors, commands, aiResults] = await Promise.all([
      SensorReading.find()
        .sort({ createdAt: -1 })
        .limit(limit)
        .lean(),

      ActuatorCommand.find()
        .sort({ createdAt: -1 })
        .limit(limit)
        .lean(),

      AiResult.find()
        .sort({ createdAt: -1 })
        .limit(limit)
        .lean(),
    ]);

    res.json({
      status: "success",

      sensor_count: sensors.length,
      command_count: commands.length,
      ai_result_count: aiResults.length,

      sensors,
      commands,
      ai_results: aiResults,
    });
  } catch (error) {
    console.error("Gagal mengambil history MongoDB:", error.message);

    res.status(500).json({
      status: "error",
      message: "Gagal mengambil riwayat dari MongoDB",
    });
  }
});

app.post("/api/sensor", (req, res) => {
  try {
    if (!channel) {
      return res.status(503).json({
        status: "error",
        message: "RabbitMQ belum terhubung",
      });
    }

    const temperature = Number(req.body.temperature);
    const humidity = Number(req.body.humidity);

    if (
      !Number.isFinite(temperature) ||
      !Number.isFinite(humidity)
    ) {
      return res.status(400).json({
        status: "error",
        message: "temperature dan humidity harus berupa angka",
      });
    }

    const sensorData = {
      node_id:
        req.body.node_id || "SENSOR_VANILI_01",

      temperature,
      humidity,

      timestamp: new Date().toISOString(),
    };

    channel.sendToQueue(
      SENSOR_QUEUE,
      Buffer.from(JSON.stringify(sensorData)),
      { persistent: true }
    );

    res.json({
      status: "success",
      message: "Data sensor diterima server",
      data: sensorData,
    });
  } catch (error) {
    res.status(500).json({
      status: "error",
      message: error.message,
    });
  }
});

app.get("/api/command/:nodeId", (req, res) => {
  const nodeId = req.params.nodeId;

  if (nodeId !== ACTUATOR_NODE_ID) {
    return res.json({
      node_id: nodeId,
      command: "OFF",
      duration_seconds: 0,
      reason: "Node aktuator tidak dikenali",
      source: "SYSTEM",
      timestamp: new Date().toISOString(),
    });
  }

  res.json(getCurrentCommand());
});

Promise.all([
  connectMongoDB(),
  connectRabbitMQ(),
])
  .then(() => {
    app.listen(PORT, "0.0.0.0", () => {
      console.log(
        `Server running on http://localhost:${PORT}`
      );
    });
  })
  .catch((error) => {
    console.error(
      "Gagal menjalankan Smart Greenhouse Server:",
      error.message
    );
  });