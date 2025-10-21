const BROKER_URL = 'ws://localhost:9001';
const MQTT_OPTS = {
  clean: true,
  connectTimeout: 30_000,
  keepalive: 60,
};

// ====== Tên các topic chuẩn hoá ======
// Presence: dùng retained online, và dùng Will retained "" để xoá khi ngắt đột ngột
// - publish online:   chat/presence/<id>   payload: {"id":"SV123","status":"online","ts":...} (retain=true)
// - xoá presence:     publish retained "" hoặc offline tuỳ ý
// Group chat:
// - topic:            chat/room/global
// DM (1-1):
// - subscribe:        chat/dm/<selfId>/+
// - publish to peer:  chat/dm/<peerId>/<selfId>
const topicPresence = id => `chat/presence/${id}`;
const TOPIC_PRESENCE_ALL = 'chat/presence/+';
const TOPIC_ROOM_GLOBAL = 'chat/room/global';
const topicDmSub = selfId => `chat/dm/${selfId}/+`;
const topicDmPub = (peerId, selfId) => `chat/dm/${peerId}/${selfId}`;

// ====== DOM ======
const $id = s => document.getElementById(s);
const inputId = $id('inputId');
const btnConnect = $id('btnConnect');
const connState = $id('connState');
const userList = $id('userList');
const messagesEl = $id('messages');
const btnSend = $id('btnSend');
const msgInput = $id('msgInput');
const currentRoomEl = $id('currentRoom');

// ====== State ======
let client = null;
let selfId = null;
let selected = 'global';
const onlineUsers = new Set(); // don't contain self
// Key is selected: 'global' or peerId
const threads = new Map(); // key -> [{from, text, ts}, ...]
threads.set('global', []);

// Render user list
function renderUsers() {
  userList.innerHTML = '';
  const liGlobal = document.createElement('li');
  liGlobal.textContent = '🌐  global (nhóm)';
  liGlobal.dataset.key = 'global';
  if (selected === 'global') liGlobal.classList.add('active');
  liGlobal.addEventListener('click', () => selectRoom('global'));
  userList.appendChild(liGlobal);

  [...onlineUsers].sort().forEach(uid => {
    const li = document.createElement('li');
    li.innerHTML = `<span class="dot"></span>${uid}`;
    li.dataset.key = uid;
    if (selected === uid) li.classList.add('active');
    li.addEventListener('click', () => selectRoom(uid));
    userList.appendChild(li);
  });
}

// Chọn phòng/đối tượng chat
function selectRoom(key) {
  selected = key;
  [...userList.querySelectorAll('li')].forEach(li => {
    li.classList.toggle('active', li.dataset.key === key);
  });
  currentRoomEl.textContent = key === 'global' ? 'global (nhóm)' : key;
  renderMessages();
}

function renderMessages() {
  messagesEl.innerHTML = '';
  const arr = threads.get(selected) || [];
  arr.forEach(m => {
    const row = document.createElement('div');
    row.className = 'msg' + (m.from === selfId ? ' me' : '');
    row.innerHTML = `
      <div class="meta">${m.from} • ${new Date(m.ts).toLocaleString()}</div>
      <div class="bubble">${escapeHtml(m.text)}</div>
    `;
    messagesEl.appendChild(row);
  });
  messagesEl.scrollTop = messagesEl.scrollHeight;
}

function escapeHtml(s) {
  return String(s)
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;');
}

function sendMessage() {
  if (!client || !client.connected) return;
  const text = msgInput.value.trim();
  if (!text) return;
  const payload = JSON.stringify({ from: selfId, text, ts: Date.now() });

  if (selected === 'global') {
    client.publish(TOPIC_ROOM_GLOBAL, payload, { qos: 1, retain: false });
  } else {
    client.publish(topicDmPub(selected, selfId), payload, { qos: 1, retain: false });
    pushMessage(selected, { from: selfId, text, ts: Date.now() });
  }
  msgInput.value = '';
}

function publishOnline() {
  const payload = JSON.stringify({ id: selfId, status: 'online', ts: Date.now() });
  client.publish(topicPresence(selfId), payload, { qos: 2, retain: true });
}

function publishOfflineAndEnd() {
  client.publish(topicPresence(selfId), '', { qos: 2, retain: true }, () => {
    client.end(true);
  });
}

// ====== MQTT event handlers ======
function wireMqttEvents() {
  client.on('connect', () => {
    setConnState('ONLINE');
    client.subscribe(
      {
        [TOPIC_PRESENCE_ALL]: { qos: 2 },
        [TOPIC_ROOM_GLOBAL]: { qos: 1 },
        [topicDmSub(selfId)]: { qos: 1 }
      },(err, granted) => {
        if (err) return console.error('[MQTT] Subscribe error:', err);
        console.log('[MQTT] Subscribed:', granted.map(g => `${g.topic}@q${g.qos}`).join(', '));
    }
    );

    publishOnline();

    // Dọn presence khi tab đóng/refresh
    window.addEventListener('beforeunload', () => {
      try { publishOfflineAndEnd(); } catch { /* ignore */ }
    });
  });

  client.on('reconnect', () => setConnState('CONNECTING'));
  client.on('close',     () => setConnState('DISCONNECTED'));
  client.on('error',     (err) => console.error('[MQTT] error:', err));

  client.on('message', (topic, buf, _) => {
    const text = buf.toString();
    // Presence: chat/presence/<id>
    if (topic.startsWith('chat/presence/')) {
      const uid = topic.split('/')[2];
      // Retained payload rỗng => xoá khỏi danh sách
      if (!text) {
        if (uid !== selfId) {
          onlineUsers.delete(uid);
          renderUsers();
        }
        return;
      }
      try {
        const obj = JSON.parse(text);
        if (obj.status === 'online' && uid !== selfId) {
          onlineUsers.add(uid);
          renderUsers();
        }
      } catch { /* ignore */ }
      return;
    }

    // Global room
    if (topic === TOPIC_ROOM_GLOBAL) {
      try {
        const msg = JSON.parse(text);
        pushMessage('global', msg);
      } catch {}
      return;
    }

    // DM: chat/dm/<selfId>/<peerId>
    if (topic.startsWith(`chat/dm/${selfId}/`)) {
      const from = topic.split('/')[3];
      try {
        const msg = JSON.parse(text);
        pushMessage(from, msg);
      } catch {}
      return;
    }
  });
}

function pushMessage(threadKey, msg) {
  if (!threads.has(threadKey)) threads.set(threadKey, []);
  threads.get(threadKey).push(msg);
  if (selected === threadKey) renderMessages();
}

btnConnect.addEventListener('click', () => {
  if (client && client.connected) return;

  const id = inputId.value.trim();
  if (!id) {
    alert('Vui lòng nhập MSSV để kết nối!');
    return;
  }
  selfId = id;

  const will = {
    topic: topicPresence(selfId),
    payload: '', 
    qos: 2,
    retain: true
  };

  const opts = { ...MQTT_OPTS, clientId: `webchat_${selfId}_${Math.random().toString(16).slice(2)}`, will };
  client = mqtt.connect(BROKER_URL, opts);
  setConnState('CONNECTING');
  wireMqttEvents();

  // Reset danh sách & threads khi đăng nhập user mới
  onlineUsers.clear();
  threads.clear();
  threads.set('global', []);
  selectRoom('global');
  renderUsers();
});

btnSend.addEventListener('click', sendMessage);
msgInput.addEventListener('keydown', (e) => {
  if (e.key === 'Enter') sendMessage();
});

function setConnState(state) {
  connState.textContent = state;
  connState.className = `badge ${state}`;
}
