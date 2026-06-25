require("dotenv").config();
const amqp = require("amqplib");

const SENSOR_QUEUE = process.env.SENSOR_QUEUE;

// Pilih mode demo:
// AMAN, PANAS, KERING, LEMBAP, SANGAT_PANAS, MALAM
const MODE = "PANAS";

const scenarios = {
  AMAN: {
    temperature: 28.5,
    humidity: 78.2,
    light_intensity: 620,
    condition_note: "Kondisi greenhouse stabil, suhu nyaman, kelembapan cukup."
  },
  PANAS: {
    temperature: 35.2,
    humidity: 60.5,
    light_intensity: 850,
    condition_note: "Suhu greenhouse tinggi dan kelembapan kurang mendukung."
  },
  KERING: {
    temperature: 32.4,
    humidity: 48.7,
    light_intensity: 780,
    condition_note: "Udara greenhouse cukup kering, tanaman membutuhkan peningkatan kelembapan."
  },
  LEMBAP: {
    temperature: 28.8,
    humidity: 91.0,
    light_intensity: 500,
    condition_note: "Kelembapan greenhouse sangat tinggi, risiko terlalu basah dan pertumbuhan jamur."
  },
  SANGAT_PANAS: {
    temperature: 38.1,
    humidity: 52.3,
    light_intensity: 930,
    condition_note: "Greenhouse sangat panas dan kelembapan rendah, tanaman berisiko stres berat."
  },
  MALAM: {
    temperature: 24.9,
    humidity: 88.4,
    light_intensity: 80,
    condition_note: "Kondisi malam hari, suhu rendah dan kelembapan tinggi."
  }
};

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

async function startSensorDevice() {
  const connection = await connectRabbitMQ();
  const channel = await connection.createChannel();

  await channel.assertQueue(SENSOR_QUEUE, { durable: true });

  console.log("Sensor Device Simulator jalan...");
  console.log(`Mode sensor: ${MODE}`);
  console.log(`Publish ke queue: ${SENSOR_QUEUE}`);

  setInterval(() => {
    const scenario = scenarios[MODE] || scenarios.AMAN;

    const sensorData = {
      message_type: "SENSOR_READING",
      device_id: "sensor_greenhouse_vanili_01",
      greenhouse_id: "greenhouse_kampus_01",
      plant: "vanili",
      scenario: MODE,
      temperature: scenario.temperature,
      humidity: scenario.humidity,
      light_intensity: scenario.light_intensity,
      condition_note: scenario.condition_note,
      timestamp: new Date().toISOString(),
    };

    channel.sendToQueue(
      SENSOR_QUEUE,
      Buffer.from(JSON.stringify(sensorData)),
      {
        persistent: true,
        contentType: "application/json",
      }
    );

    console.log("Data sensor terkirim:");
    console.log(sensorData);
    console.log("-".repeat(70));
  }, 7000);
}

startSensorDevice().catch((error) => {
  console.error("Sensor error:", error.message);
});