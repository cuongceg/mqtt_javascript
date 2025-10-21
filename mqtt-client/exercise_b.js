const mqtt = require('mqtt');
const fs = require('fs');
const path = require('path');

const clientId = "mqtt_js_consumer"
const brokerUrl = "mqtt://broker.emqx.io:1883";
const logsDir = path.join(process.cwd(), 'logs');
fs.mkdirSync(logsDir, { recursive: true });

/** @type {Map<string, fs.WriteStream>} */
const streams = new Map();

const client = mqtt.connect(brokerUrl, {
    clientId,
    clean: true,
    connectTimeout: 30_000,
    keepalive: 60
});

client.on('connect', () => {
    console.log(`Connected to MQTT broker at ${brokerUrl} as ${clientId}`);
    client.subscribe(
    {
        'devices/my_sensor/status': { qos: 2 },
        'devices/my_sensor/telemetry': { qos: 1 }
    },
    (err, granted) => {
        if (err) return console.error('[MQTT] Subscribe error:', err);
        console.log('[MQTT] Subscribed:', granted.map(g => `${g.topic}@q${g.qos}`).join(', '));
    }
);
});

client.on('message', (topic, payload, packet) => {
    const receiveAt = Date.now();
    const receiveAtIso = new Date(receiveAt).toISOString();
    console.log(`[MQTT] Message received on topic ${topic}`);
    const parts = String(topic).split('/');

    if (parts.length !== 3 || parts[0] !== 'devices') {
        console.warn('[MQTT] Unknown topic format:', topic);
        return;
    }

    const messageType = parts[2];

    let json;
    try {
        json = JSON.parse(payload.toString('utf8'));
    } catch (e) {
        console.error(`[MQTT] JSON parse error for topic ${topic}:`, e.message);
        return;
    }

    if (messageType === 'status') {
        handleStatus(json.clientId, json, { receiveIso: receiveAtIso, packet });
    } else if (messageType === 'telemetry') {
        handleTelemetry(json.clientId, json, { receiveIso: receiveAtIso, packet });
    }
});


function handleStatus(id, data) {
  const status = String(data.status || '').toLowerCase();

  if (status === 'online') {
    openLogIfNeeded(id,true);
  } else if (status === 'offline') {
    closeLogIfExists(id);
  } else {
    console.warn(`[MQTT] Unknown status "${data.status}" for client ${id}`);
  }
}

function handleTelemetry(id, data, { receiveIso }) {
  const stream = streams.get(id);
  if (!stream) {
    return;
  }

  const sendTs = typeof data.ts === 'number' ? data.ts : Date.parse(data.ts || '');
  const sendIso = isFinite(sendTs) ? new Date(sendTs).toISOString() : '';

  const temperature = (data.temperature ?? '');
  const humidity = (data.humidity ?? '');

  const line = `${receiveIso},${sendIso},${temperature},${humidity}\n`;
  stream.write(line);
}

function openLogIfNeeded(id, appendHeader = false) {
  if (streams.has(id)) return;

  const filePath = path.join(logsDir, `${sanitize(id)}.log`);
  const stream = fs.createWriteStream(filePath, { flags: 'a' });
  streams.set(id, stream);

  if (appendHeader && isFileEmpty(filePath)) {
    stream.write(`# clientId=${id}\n`);
    stream.write(`# columns: receive_iso,send_iso,temperature,humidity\n`);
  }
  console.log(`[FILE] Opened log for ${id} -> ${filePath}`);
}

function closeLogIfExists(id) {
  const stream = streams.get(id);
  if (!stream) return;
  stream.end(() => {
    console.log(`[FILE] Closed log for ${id}`);
  });
  streams.delete(id);
}

function sanitize(name) {
  return String(name).replace(/[^\w.-]+/g, '_');
}
function isFileEmpty(filePath) {
  try {
    const stat = fs.statSync(filePath);
    return stat.size === 0;
  } catch {
    return true;
  }
}

function shutdown() {
  console.log('\n[SYS] Shutting down...');
  for (const [id, stream] of streams.entries()) {
    try {
      stream.end();
    } catch {}
  }
  client.end(true, () => process.exit(0));
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

client.on('reconnect', () => console.log('[MQTT] Reconnecting...'));
client.on('close',     () => console.log('[MQTT] Connection closed'));
client.on('error',     (err) => console.error('[MQTT] Error:', err));

