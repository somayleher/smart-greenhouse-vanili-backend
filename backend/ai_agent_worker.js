const path = require("path");
require("dotenv").config({ path: path.join(__dirname, "../.env") });

const amqp = require("amqplib");

const AI_ENABLED =
String(process.env.AI_ENABLED || "false").toLowerCase() === "true";

const AI_ANALYSIS_QUEUE =
process.env.AI_ANALYSIS_QUEUE || "ai_analysis_queue";

const AI_RESULT_QUEUE =
process.env.AI_RESULT_QUEUE || "ai_result_queue";

function removeTrailingSlash(value) {
let result = String(value || "");

while (result.endsWith("/")) {
result = result.slice(0, -1);
}

return result;
}

const AI_BASE_URL = removeTrailingSlash(
process.env.AI_BASE_URL || "https://ai.sumopod.com"
);

const AI_CHAT_PATH =
process.env.AI_CHAT_PATH || "/v1/chat/completions";

const AI_API_KEY = process.env.AI_API_KEY || "";
const AI_MODEL = process.env.AI_MODEL || "";

const RABBITMQ_CONFIG = {
protocol: "amqp",
hostname: process.env.RABBITMQ_HOST,
port: Number(process.env.RABBITMQ_PORT || 5672),
username: process.env.RABBITMQ_USER,
password: process.env.RABBITMQ_PASS,
vhost: process.env.RABBITMQ_VHOST || "/",
};

function round(value, digits = 2) {
return Number(Number(value).toFixed(digits));
}

function average(values) {
if (!Array.isArray(values) || values.length === 0) {
return 0;
}

const total = values.reduce((sum, value) => {
return sum + Number(value || 0);
}, 0);

return total / values.length;
}

function getValue(item, firstKey, secondKey) {
if (!item) {
return 0;
}

if (item[firstKey] !== undefined && item[firstKey] !== null) {
return Number(item[firstKey]);
}

return Number(item[secondKey] || 0);
}

function buildTrendSummary(sensorHistory, pumpHistory) {
const history = Array.isArray(sensorHistory) ? sensorHistory : [];
const pumpCommands = Array.isArray(pumpHistory) ? pumpHistory : [];

const temperatures = history.map((item) => {
return getValue(item, "avg_temperature", "raw_temperature");
});

const humidities = history.map((item) => {
return getValue(item, "avg_humidity", "raw_humidity");
});

const first = history.length > 0 ? history[0] : null;
const last = history.length > 0 ? history[history.length - 1] : null;

return {
history_count: history.length,


start: first
  ? {
      temperature: getValue(first, "avg_temperature", "raw_temperature"),
      humidity: getValue(first, "avg_humidity", "raw_humidity"),
      timestamp: first.timestamp || null,
    }
  : null,

latest: last
  ? {
      temperature: getValue(last, "avg_temperature", "raw_temperature"),
      humidity: getValue(last, "avg_humidity", "raw_humidity"),
      timestamp: last.timestamp || null,
    }
  : null,

temperature: {
  average: temperatures.length ? round(average(temperatures)) : null,
  min: temperatures.length ? round(Math.min(...temperatures)) : null,
  max: temperatures.length ? round(Math.max(...temperatures)) : null,
  change:
    first && last
      ? round(
          getValue(last, "avg_temperature", "raw_temperature") -
            getValue(first, "avg_temperature", "raw_temperature")
        )
      : null,
},

humidity: {
  average: humidities.length ? round(average(humidities)) : null,
  min: humidities.length ? round(Math.min(...humidities)) : null,
  max: humidities.length ? round(Math.max(...humidities)) : null,
  change:
    first && last
      ? round(
          getValue(last, "avg_humidity", "raw_humidity") -
            getValue(first, "avg_humidity", "raw_humidity")
        )
      : null,
},

recent_readings: history.slice(-24),
recent_pump_commands: pumpCommands.slice(-15),


};
}

function getJsonText(content) {
const text = String(content || "").trim();

const start = text.indexOf("{");
const end = text.lastIndexOf("}");

if (start !== -1 && end !== -1 && end > start) {
return text.slice(start, end + 1);
}

return text;
}

function clampNumber(value, min, max, fallback) {
const parsed = Number(value);

if (!Number.isFinite(parsed)) {
return fallback;
}

return Math.min(Math.max(parsed, min), max);
}

function validateAiResponse(rawResult, requestId) {
const allowedCommands = ["ON", "OFF"];

const allowedStatuses = [
"NORMAL",
"LOW_HUMIDITY",
"HIGH_TEMPERATURE",
"HIGH_TEMPERATURE_HIGH_HUMIDITY",
"SENSOR_ANOMALY",
"OTHER",
];

const rawCommand = String(
rawResult.command_recommendation || rawResult.command || "OFF"
).toUpperCase();

const rawStatus = String(rawResult.status || "OTHER").toUpperCase();

const recommendation =
rawResult.recommendation && typeof rawResult.recommendation === "object"
? rawResult.recommendation
: {};

return {
request_id: requestId || null,


command_recommendation: allowedCommands.includes(rawCommand)
  ? rawCommand
  : "OFF",

status: allowedStatuses.includes(rawStatus) ? rawStatus : "OTHER",

reason: String(rawResult.reason || "AI tidak memberikan alasan."),

recommended_action: String(
  rawResult.recommended_action ||
    "Lanjutkan pemantauan kondisi greenhouse."
),

confidence: clampNumber(rawResult.confidence, 0.7, 0.95, 0.75),

recommendation: {
  min_humidity: clampNumber(
    recommendation.min_humidity,
    60,
    80,
    null
  ),

  max_humidity_for_mist: clampNumber(
    recommendation.max_humidity_for_mist,
    75,
    90,
    null
  ),

  spray_duration_seconds: clampNumber(
    recommendation.spray_duration_seconds,
    3,
    20,
    null
  ),

  cooldown_seconds: clampNumber(
    recommendation.cooldown_seconds,
    30,
    300,
    null
  ),
},

model: AI_MODEL || null,
timestamp: new Date().toISOString(),


};
}

function buildMessages(payload) {
const trendSummary = buildTrendSummary(
payload.sensor_history,
payload.pump_command_history
);

const systemPrompt = [
"Kamu adalah AI Agent pendukung untuk Smart Greenhouse tanaman vanili.",
"Kamu hanya memberi rekomendasi analisis dan tidak boleh mengendalikan relay atau pompa secara langsung.",
"Gunakan current_control_config sebagai aturan keras.",
"Batas max_humidity_for_mist adalah batas kelembapan tinggi untuk mist maker.",
"Jangan pernah menyebut kelembapan tinggi dan jangan gunakan status HIGH_TEMPERATURE_HIGH_HUMIDITY jika latest_sensor_average.humidity masih di bawah max_humidity_for_mist.",
"Jika average humidity lebih besar atau sama dengan max_humidity_for_mist dan average temperature lebih besar atau sama dengan max_temperature: command_recommendation OFF, status HIGH_TEMPERATURE_HIGH_HUMIDITY, sarankan ventilasi atau kipas.",
"Jika average humidity lebih kecil atau sama dengan min_humidity: command_recommendation ON, status LOW_HUMIDITY.",
"Jika average temperature lebih besar atau sama dengan max_temperature dan average humidity masih di bawah max_humidity_for_mist: command_recommendation ON, status HIGH_TEMPERATURE.",
"Jika tidak memenuhi kondisi di atas: command_recommendation OFF, status NORMAL.",
"Gunakan SENSOR_ANOMALY hanya jika nilai sensor tidak masuk akal atau tren data sangat tidak konsisten.",
"Nilai confidence wajib angka antara 0.70 sampai 0.95, bukan persen.",
"Recommendation hanya saran parameter dan tidak boleh mengubah alat secara langsung.",
"Jawab hanya JSON valid tanpa markdown dan tanpa teks tambahan.",
'Format wajib: {"command_recommendation":"ON atau OFF","status":"NORMAL | LOW_HUMIDITY | HIGH_TEMPERATURE | HIGH_TEMPERATURE_HIGH_HUMIDITY | SENSOR_ANOMALY | OTHER","reason":"penjelasan singkat bahasa Indonesia","recommended_action":"tindakan yang disarankan","confidence":0.75,"recommendation":{"min_humidity":null,"max_humidity_for_mist":null,"spray_duration_seconds":null,"cooldown_seconds":null}}',
].join(" ");

const userPrompt = JSON.stringify(
{
request_id: payload.request_id,
trigger: payload.trigger,
latest_sensor_raw: payload.latest_sensor_raw,
latest_sensor_average: payload.latest_sensor_average,
current_control_config: payload.control_config,
latest_rule_based_command: payload.latest_command,
trend_summary: trendSummary,
},
null,
2
);

return [
{
role: "system",
content: systemPrompt,
},
{
role: "user",
content: userPrompt,
},
];
}


async function callAi(payload) {
const response = await fetch(AI_BASE_URL + AI_CHAT_PATH, {
method: "POST",


headers: {
  "Content-Type": "application/json",
  Authorization: "Bearer " + AI_API_KEY,
},

body: JSON.stringify({
  model: AI_MODEL,
  temperature: 0.2,
  messages: buildMessages(payload),
}),


});

const responseText = await response.text();

if (!response.ok) {
throw new Error(
"AI API gagal (" +
response.status +
"): " +
responseText.slice(0, 300)
);
}

let responseJson;

try {
responseJson = JSON.parse(responseText);
} catch (error) {
throw new Error("Respons AI bukan JSON API yang valid.");
}

const content =
responseJson &&
responseJson.choices &&
responseJson.choices[0] &&
responseJson.choices[0].message
? responseJson.choices[0].message.content
: responseJson.output_text || "";

if (!content) {
throw new Error("Respons AI tidak memiliki isi.");
}

let parsedAiResult;

try {
parsedAiResult = JSON.parse(getJsonText(content));
} catch (error) {
throw new Error(
"AI mengirim format bukan JSON: " + String(content).slice(0, 300)
);
}

return validateAiResponse(parsedAiResult, payload.request_id);
}

function buildErrorResult(payload, errorMessage) {
return {
request_id: payload.request_id || null,
command_recommendation: "OFF",
status: "OTHER",
reason: "Analisis AI gagal: " + errorMessage,
recommended_action:
"Gunakan rule-based controller sebagai pengendali utama dan periksa konfigurasi AI.",
confidence: 0,
recommendation: {
min_humidity: null,
max_humidity_for_mist: null,
spray_duration_seconds: null,
cooldown_seconds: null,
},
model: AI_MODEL || null,
timestamp: new Date().toISOString(),
};
}

async function startWorker() {
if (!AI_ENABLED) {
console.log("AI_ENABLED=false. Worker AI tidak dijalankan.");
return;
}

if (!AI_API_KEY || !AI_MODEL) {
console.error("AI_API_KEY atau AI_MODEL masih kosong.");
return;
}

if (typeof fetch !== "function") {
console.error(
"Node.js kamu belum mendukung fetch. Gunakan Node.js versi 18 atau lebih baru."
);
return;
}

const connection = await amqp.connect(RABBITMQ_CONFIG);
const channel = await connection.createChannel();

await channel.assertQueue(AI_ANALYSIS_QUEUE, {
durable: true,
});

await channel.assertQueue(AI_RESULT_QUEUE, {
durable: true,
});

channel.prefetch(1);

console.log("AI Worker terhubung ke RabbitMQ");
console.log("Model:", AI_MODEL);
console.log("Menunggu data dari:", AI_ANALYSIS_QUEUE);

channel.consume(AI_ANALYSIS_QUEUE, async (message) => {
if (!message) {
return;
}


let payload = null;

try {
  payload = JSON.parse(message.content.toString());

  console.log(
    "Memproses AI request " +
      payload.request_id +
      " | trigger: " +
      payload.trigger
  );

  const aiResult = await callAi(payload);

  channel.sendToQueue(
    AI_RESULT_QUEUE,
    Buffer.from(JSON.stringify(aiResult)),
    { persistent: true }
  );

  console.log("Hasil AI dikirim ke:", AI_RESULT_QUEUE);

  channel.ack(message);
} catch (error) {
  console.error("AI Worker error:", error.message);

  const errorResult = buildErrorResult(
    payload || {},
    error.message
  );

  channel.sendToQueue(
    AI_RESULT_QUEUE,
    Buffer.from(JSON.stringify(errorResult)),
    { persistent: true }
  );

  channel.ack(message);
}

});

connection.on("error", (error) => {
console.error("RabbitMQ AI Worker error:", error.message);
});

connection.on("close", () => {
console.error("Koneksi AI Worker tertutup.");
});
}

startWorker().catch((error) => {
console.error("Gagal menjalankan AI Worker:", error.message);
});
