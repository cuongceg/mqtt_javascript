const mqtt = require('mqtt');

const clientId = "mqtt_js_" + Math.random().toString(16).substr(2, 8);
const brokerUrl = "mqtt://broker.emqx.io:1883";

const statusTopic = `devices/my_sensor/status`;
const dataTopic = `devices/my_sensor/telemetry`;

const willPayload = JSON.stringify({
    clientId,
    status: "offline",
    timestamp: new Date().toISOString(),
    reason: "Unexpected disconnection"
})

const client = mqtt.connect(brokerUrl, {
    clientId,
    clean: true,
    connectTimeout: 30_000,
    keepalive: 60,
    will: {
        topic: statusTopic,
        payload: willPayload,
        qos: 2,
        retain: true
    }
});

client.on('connect', () => {
    console.log(`Connected to MQTT broker at ${brokerUrl} as ${clientId}`);

    const onlinePayload = JSON.stringify({
        clientId,
        status: "online",
        timestamp: new Date().toISOString()
    });

    client.publish(statusTopic, onlinePayload, { qos: 2, retain: true }, (err) => {
        if (err) {
            console.error('Failed to publish online status:', err);
        } else {
            console.log('Published online status');
        }
    });

    const timer = setInterval(() => {
        const payload = {
            clientId,
            ts: Date.now(),
            temperature: +(20 + Math.random() * 10).toFixed(2), 
            humidity: +(40 + Math.random() * 20).toFixed(2)    
        };
        client.publish(dataTopic, JSON.stringify(payload), { qos: 1, retain: false }, (err) => {
            if (err) console.error('[MQTT] Publish telemetry failed:', err);
        });
    }, 1000);

    setTimeout(() => {
        clearInterval(timer);

        const offlinePayload = JSON.stringify({
            clientId,
            status: "offline",
            timestamp: new Date().toISOString(),
            reason: "Client shutting down"
        });
        
        client.publish(statusTopic, offlinePayload, { qos: 2, retain: true }, (err) => {
            if (err) {
                console.error('Failed to publish offline status:', err);
            } else {
                console.log('Published offline status');
            }
            client.end(true, () => console.log('[MQTT] Disconnected'));
        });
    }, 60_000);
});

client.on('reconnect', () => console.log('[MQTT] Reconnecting...'));
client.on('close',     () => console.log('[MQTT] Connection closed'));
client.on('end',       () => console.log('[MQTT] Client ended'));
client.on('error',     (err) => console.error('[MQTT] Error:', err));
