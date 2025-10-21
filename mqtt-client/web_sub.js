const mqtt = require('mqtt');
const c = mqtt.connect('ws://localhost:9001', {
  clientId: 'ws_sub_' + Math.random().toString(16).slice(2),
  connectTimeout: 5000,
});
c.on('connect', () => {
  console.log('[WS] connected');
  c.subscribe('chat/room/global', { qos: 1 }, (e) => {
    if (e) console.error('sub error', e.message);
    else   console.log('subscribed chat/room/global');
  });
});
c.on('message', (t, p) => console.log('[WS RX]', t, p.toString()));
c.on('error', (e) => console.error('[WS ERR]', e.message));
