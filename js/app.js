import { makeIdentity } from './crypto.js';
import { MultipathBonding } from './multipath.js';
import { Mesh } from './mesh.js';
import { Discovery } from './discovery.js';
import {
  attachBroadcastChannel, attachTrysteroChannel, attachRelayChannel,
  createManualOffer, acceptManualOffer, finishManualOffer, extractPeerId,
} from './channels.js';
import { VideoSender, VideoReceiver } from './video.js';

const $ = id => document.getElementById(id);
const ROOM = 'meshvideo-' + (location.pathname.split('/').pop() || 'demo');

// Доверенные WSS-релеи — впиши свои, если есть инфраструктура
const TRUSTED_RELAYS = [];

// Через сколько мс после старта предложить фолбэк на публичные трекеры (если нет соседей)
const TRACKER_AUTO_OFFER_MS = 15000;

const state = {
  identity: null, mesh: null, discovery: null,
  mp: null, room: null,
  videoSender: null, videoReceiver: null,
  channelStatus: new Map(),
  peerChannels: new Map(),   // peerId -> mp channel id
  manualPeers: new Map(),    // peerId -> { pc, dc }
  videoMode: 'balanced',
  trackersEnabled: false,
  trysteroStarted: false,
  pendingOfferPc: null,
  pendingOfferDc: null,
  pendingOfferPeerId: null,
};

const log = (msg, cls = '') => {
  const el = document.createElement('div');
  el.className = cls;
  el.textContent = `[${new Date().toLocaleTimeString()}] ${msg}`;
  $('log').prepend(el);
};

function setStatus(text, ok = null) {
  $('auto-status').textContent = text;
  $('status-dot').className = 'dot' + (ok === true ? ' ok' : ok === false ? ' err' : '');
}

// ================= BOOTSTRAP =================
(async () => {
  try {
    setStatus('Генерация идентичности…');
    state.identity = await makeIdentity();
    $('node-id').textContent = state.identity.id;
    log('identity: ' + state.identity.id);

    state.discovery = new Discovery();
    state.discovery.onChange(renderNetInfo);
    state.discovery.init().catch(() => {});

    state.mesh = new Mesh(state.identity.id);
    state.mesh.onLog = m => log(m);
    state.mesh.onDeliver = env => log(`📩 from ${env.from.slice(0,6)}: ${JSON.stringify(env.payload).slice(0,80)}`, 'in');

    state.mp = new MultipathBonding({ mode: state.videoMode });
    state.mp.onStats = updateMpStats;
    state.mp.onChannelUpdate = (id, info) => log(`channel ${id} loss=${info.loss.toFixed(2)}`, 'warn');

    state.videoReceiver = new VideoReceiver(state.mp, $('remote-canvas'));
    state.videoReceiver.start();

    await startLocalDiscovery();
    setStatus('Локальный поиск активен', true);
    setInterval(() => state.mesh.flushStore(), 5000);
    renderChannels();
    renderPeers();

    // Предложить фолбэк, если соседей нет
    setTimeout(() => {
      if (state.mesh.peers.size === 0 && !state.trackersEnabled) {
        $('tracker-status').innerHTML =
          '⚠️ Локальных узлов не найдено. Включи «Публичные P2P-трекеры» или создай прямое приглашение.';
      }
    }, TRACKER_AUTO_OFFER_MS);

    if ('serviceWorker' in navigator) {
      navigator.serviceWorker.register('./sw.js').catch(() => {});
    }
  } catch (e) {
    console.error(e);
    setStatus('Ошибка: ' + e.message, false);
  }
})();

async function startLocalDiscovery() {
  setStatus('Локальные каналы…');

  // 1. BroadcastChannel — мгновенный локальный канал (вкладки/устройство)
  const bc = attachBroadcastChannel(state.mp, ROOM, state.identity.id);
  if (bc) {
    state.channelStatus.set(bc.id, 'ok');
    log('➕ ' + bc.id);
  }

  // 2. Доверенные WSS-релеи (если настроены)
  for (const url of TRUSTED_RELAYS) {
    state.channelStatus.set(`relay:${url}`, 'pending');
    renderChannels();
    try {
      const r = await attachRelayChannel(state.mp, url, state.identity.id, { priority: 0.8 });
      state.channelStatus.set(r.id, 'ok');
      log('➕ ' + r.id);
    } catch (e) {
      state.channelStatus.set(`relay:${url}`, 'err');
      log('⚠️ ' + url + ': ' + e.message, 'err');
    }
    renderChannels();
  }

  // 3. Трекеры — выключены по умолчанию
  state.channelStatus.set('tracker:*', 'disabled');
  renderChannels();
}

// ================= TRACKERS (fallback) =================
async function enableTrackers() {
  if (state.trysteroStarted) return;
  state.trysteroStarted = true;
  setStatus('Подключение к публичным трекерам…');

  const { joinRoom } = await import('https://esm.sh/trystero@0.21/torrent');
  state.room = joinRoom({ appId: 'meshvideo-v5' }, ROOM);

  const [sendMp, onMp]   = state.room.makeAction('mp');
  const [sendMesh, onMesh] = state.room.makeAction('mesh');
  const [sendHello, onHello] = state.room.makeAction('hello');

  state._sendMpTrystero = sendMp;
  state._sendMeshTrystero = sendMesh;

  onMp((data, peerId) => {
    const chId = state.peerChannels.get(peerId);
    if (chId) state.mp.receive(data, chId);
  });
  onMesh((env, peerId) => state.mesh.receive(env, peerId));
  onHello((data, peerId) => log(`👋 tracker hello ${peerId.slice(0,6)}`, 'in'));

  state.room.onPeerJoin(peerId => {
    log(`🟢 tracker peer ${peerId.slice(0,8)}`, 'in');
    const chId = attachTrysteroChannel(state.mp, sendMp, peerId);
    state.peerChannels.set(peerId, chId);
    state.channelStatus.set(chId, 'ok');

    state.mesh.addPeer({
      id: peerId,
      send: (env) => { try { sendMesh(env, peerId); } catch {} },
    });

    renderChannels();
    renderPeers();
  });

  state.room.onPeerLeave(peerId => {
    log(`🔴 tracker peer ${peerId.slice(0,8)}`, 'warn');
    const chId = state.peerChannels.get(peerId);
    if (chId) { state.mp.removeChannel(chId); state.channelStatus.delete(chId); }
    state.peerChannels.delete(peerId);
    state.mesh.removePeer(peerId);
    renderChannels();
    renderPeers();
  });

  state.channelStatus.set('tracker:*', 'ok');
  $('tracker-status').textContent = 'включены';
  setStatus('Трекеры включены как резерв', true);
  renderChannels();
}

function disableTrackers() {
  if (state.room) {
    try { state.room.leave(); } catch {}
    state.room = null;
  }
  state.trysteroStarted = false;
  state.channelStatus.set('tracker:*', 'disabled');
  $('tracker-status').textContent = 'отключено';
  // Чистим tracker-каналы
  for (const [peerId, chId] of state.peerChannels) {
    if (chId.startsWith('tracker:')) {
      state.mp.removeChannel(chId);
      state.mesh.removePeer(peerId);
      state.peerChannels.delete(peerId);
      state.channelStatus.delete(chId);
    }
  }
  renderChannels();
  renderPeers();
}

$('trackers-toggle').onchange = (e) => {
  state.trackersEnabled = e.target.checked;
  if (state.trackersEnabled) enableTrackers();
  else disableTrackers();
};

// ================= MANUAL PAIRING =================
$('pair-offer').onclick = async () => {
  try {
    $('pair-status').textContent = 'создаём приглашение…';
    const { payload, pc, dc } = await createManualOffer(state.identity.id);
    state.pendingOfferPc = pc;
    state.pendingOfferDc = dc;
    $('pair-payload').value = payload;
    $('pair-status').textContent = 'Приглашение готово. Отправь его другой стороне.';
    log('📋 offer created');

    // Ждём открытия DC
    dc.onopen = () => {
      registerManualPeer(dc, 'pending');
    };
    dc.onmessage = (e) => handleManualMessage(dc, e.data);
  } catch (e) {
    $('pair-status').textContent = 'Ошибка: ' + e.message;
  }
};

$('pair-accept').onclick = async () => {
  const b64 = $('pair-payload').value.trim();
  if (!b64) { $('pair-status').textContent = 'Вставь приглашение'; return; }
  try {
    $('pair-status').textContent = 'обрабатываем…';
    const { payload, pc, dcPromise } = await acceptManualOffer(b64);
    const dc = await dcPromise;
    const remoteId = extractPeerId(b64) || 'peer';
    registerManualPeer(dc, remoteId);
    dc.onmessage = (e) => handleManualMessage(dc, e.data);
    $('pair-payload').value = payload;
    $('pair-status').textContent = 'Ответ готов. Отправь его обратно первой стороне.';
    log('📋 answer created');
  } catch (e) {
    $('pair-status').textContent = 'Ошибка: ' + e.message;
  }
};

// Финальный шаг на A: принять answer
async function acceptAnswer(b64) {
  if (!state.pendingOfferPc) { $('pair-status').textContent = 'Сначала создай приглашение'; return; }
  try {
    await finishManualOffer(state.pendingOfferPc, b64);
    $('pair-status').textContent = 'Готово — ждём открытия канала…';
  } catch (e) {
    $('pair-status').textContent = 'Ошибка: ' + e.message;
  }
}

function registerManualPeer(dc, peerId) {
  const chId = `p2p:${peerId.slice(0, 8)}`;
  state.mp.addChannel(chId, (encoded) => {
    if (dc.readyState === 'open') dc.send('m' + encoded);
  }, 1.0);
  state.channelStatus.set(chId, 'ok');

  state.mesh.addPeer({
    id: peerId,
    send: (env) => {
      if (dc.readyState === 'open') dc.send('h' + JSON.stringify(env));
    },
  });

  state.manualPeers.set(peerId, { dc });
  state.peerChannels.set(peerId, chId);

  $('pair-status').textContent = `✅ прямое подключение: ${peerId.slice(0,8)}`;
  log(`🔗 manual peer ${peerId.slice(0,8)}`, 'in');
  renderChannels();
  renderPeers();
}

function handleManualMessage(dc, raw) {
  const tag = raw[0];
  const payload = raw.slice(1);
  if (tag === 'm') {
    // mp-packet от manual-peer
    const peerId = [...state.manualPeers.keys()].find(pid =>
      state.manualPeers.get(pid).dc === dc);
    if (peerId) {
      const chId = state.peerChannels.get(peerId);
      if (chId) state.mp.receive(payload, chId);
    }
  } else if (tag === 'h') {
    try { state.mesh.receive(JSON.parse(payload), 'manual'); } catch {}
  } else if (tag === 'a') {
    // answer от B (шлётся поверх того же DC как fallback)
    // не используется, т.к. answer идёт по основному каналу
  }
}

$('pair-copy').onclick = async () => {
  const txt = $('pair-payload').value;
  if (!txt) return;
  try {
    await navigator.clipboard.writeText(txt);
    $('pair-status').textContent = 'Скопировано в буфер';
  } catch {
    $('pair-payload').select();
    document.execCommand?.('copy');
    $('pair-status').textContent = 'Скопировано';
  }
};

$('pair-show').onclick = async () => {
  const txt = $('pair-payload').value;
  if (!txt) { $('pair-status').textContent = 'Сначала создай приглашение'; return; }
  try {
    const { default: QRCode } = await import('https://esm.sh/qrcode@1.5');
    const canvas = await QRCode.toCanvas(txt, { width: 260, margin: 1 });
    $('pair-qr').innerHTML = '';
    $('pair-qr').appendChild(canvas);
  } catch (e) {
    $('pair-status').textContent = 'QR: ' + e.message;
  }
};

$('pair-scan').onclick = async () => {
  if (!('BarcodeDetector' in window)) {
    $('pair-status').textContent = 'QR-сканер не поддерживается — используй вставку';
    return;
  }
  const v = $('pair-video');
  v.style.display = 'block';
  try {
    const det = new BarcodeDetector({ formats: ['qr_code'] });
    const stream = await navigator.mediaDevices.getUserMedia({
      video: { facingMode: 'environment' }
    });
    v.srcObject = stream;
    await v.play();
    const scanned = await new Promise((resolve) => {
      const tick = async () => {
        try {
          const codes = await det.detect(v);
          if (codes.length) return resolve(codes[0].rawValue);
        } catch {}
        requestAnimationFrame(tick);
      };
      tick();
    });
    stream.getTracks().forEach(t => t.stop());
    $('pair-payload').value = scanned;
    $('pair-status').textContent = '✅ QR считан';
  } catch (e) {
    $('pair-status').textContent = 'Ошибка: ' + e.message;
  } finally {
    v.style.display = 'none';
    v.srcObject = null;
  }
};

// Кнопка "Принять" также принимает answer от B (второй шаг)
// Если в поле лежит ответ после того как мы создали offer — определяем по состоянию
document.addEventListener('input', (e) => {
  if (e.target.id !== 'pair-payload') return;
  // автоопределение: если у нас есть pendingOfferPc и в поле появился новый payload — попробуем принять
  if (state.pendingOfferPc && e.target.value.trim().length > 20) {
    // не автоматически, чтобы не путать — пользователь сам нажмёт «Принять»
  }
});
// Перехватываем «Принять» для second-step
const _origAccept = $('pair-accept').onclick;
$('pair-accept').onclick = async () => {
  if (state.pendingOfferPc && $('pair-payload').value.trim()) {
    // если у нас уже есть offer и ввели новый payload — это может быть answer
    try {
      const probe = JSON.parse(atob($('pair-payload').value.trim()));
      if (probe.type === 'answer') {
        await acceptAnswer($('pair-payload').value.trim());
        return;
      }
    } catch {}
  }
  await _origAccept();
};

// ================= RENDER =================
function renderChannels() {
  const el = $('channels-list');
  el.innerHTML = '';
  for (const [id, status] of state.channelStatus) {
    const s = document.createElement('span');
    s.className = 'ch ' + (status === 'ok' ? 'ok' : status === 'err' ? 'err' : status === 'disabled' ? 'disabled' : 'pending');
    s.textContent = status === 'disabled' ? `${id} (off)` : id;
    el.appendChild(s);
  }
  $('chan-count').textContent = [...state.channelStatus.values()].filter(v => v === 'ok').length;
}

function renderPeers() {
  const el = $('peers-list');
  el.innerHTML = '';
  const peers = [...state.mesh.peers.keys()];
  for (const pid of peers) {
    const chId = state.peerChannels.get(pid);
    const kind = chId?.split(':')[0] || 'mesh';
    const d = document.createElement('div');
    d.className = 'peer on';
    d.textContent = `${pid.slice(0,10)}… (${kind})`;
    el.appendChild(d);
  }
  if (!peers.length) el.innerHTML = '<div class="peer">пока никого</div>';
  $('peer-count').textContent = peers.length;
}

function renderNetInfo(s) {
  const grid = $('net-info');
  const rows = [];
  if (s.connection) {
    rows.push(['Статус', s.online ? '🟢 online' : '🔴 offline']);
    rows.push(['Тип', s.connection.type]);
    rows.push(['Effective', s.connection.effectiveType]);
    if (s.connection.downlinkMbps != null) rows.push(['Downlink', `${s.connection.downlinkMbps} Mbps`]);
    if (s.connection.rttMs != null) rows.push(['RTT', `${s.connection.rttMs} ms`]);
  }
  if (s.publicIp) rows.push(['Public IP', s.publicIp]);
  if (s.battery) rows.push(['Батарея', `${Math.round(s.battery.level * 100)}%${s.battery.charging ? ' ⚡' : ''}`]);
  if (s.storage) rows.push(['Storage', `${Math.round(s.storage.quota / 1e6)} MB`]);

  grid.innerHTML = rows.map(([k, v]) =>
    `<div class="kv"><span>${k}</span><b>${v ?? '—'}</b></div>`
  ).join('');

  const capsEl = document.createElement('div');
  capsEl.className = 'caps';
  capsEl.innerHTML = Object.entries(s.capabilities).map(([k, v]) =>
    `<span class="cap ${v ? 'on' : 'off'}">${k} ${v ? '✓' : '✗'}</span>`
  ).join('');
  grid.appendChild(capsEl);
}

function updateMpStats(s) {
  $('stats-rx').textContent = s.rx;
  $('mp-stats').textContent =
    `tx:${s.tx} (+${s.txFec} fec) · rx:${s.rx} · dup:${s.rxDup} (отброшено) · fec-rec:${s.rxRecovered} · nacks:${s.nacks}`;
}

// ================= MODE =================
document.querySelectorAll('.mode-btn').forEach(btn => {
  btn.addEventListener('click', () => {
    document.querySelectorAll('.mode-btn').forEach(b => b.classList.remove('active'));
    btn.classList.add('active');
    const mode = btn.dataset.mode;
    state.videoMode = mode;
    state.mp.setMode(mode);
    state.videoSender?.setMode(mode);
    log('mode: ' + mode);
  });
});

// ================= VIDEO =================
$('start-video').onclick = async () => {
  try {
    const stream = await navigator.mediaDevices.getUserMedia({
      video: { width: 1280, height: 720, frameRate: 30 }, audio: false,
    });
    $('local-video').srcObject = stream;
    state.videoSender = new VideoSender(state.mp, stream, state.videoMode);
    await state.videoSender.start();
    $('start-video').disabled = true;
    $('stop-video').disabled = false;
    log('📹 video started (' + state.videoMode + ')');
  } catch (e) {
    log('⚠️ video: ' + e.message, 'err');
  }
};

$('stop-video').onclick = () => {
  $('local-video').srcObject?.getTracks().forEach(t => t.stop());
  $('local-video').srcObject = null;
  state.videoSender?.stop();
  state.videoSender = null;
  $('start-video').disabled = false;
  $('stop-video').disabled = true;
};

// ================= MESH MSG =================
$('send-msg').onclick = () => {
  const text = $('msg-input').value.trim();
  if (!text) return;
  state.mesh.send(null, { text }, 'text');
  $('msg-input').value = '';
};