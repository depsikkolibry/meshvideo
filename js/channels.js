// Транспорты и прямое P2P-подключение без серверов сигналинга

export function attachBroadcastChannel(mp, roomName, nodeId) {
  if (!('BroadcastChannel' in window)) return null;
  const bc = new BroadcastChannel(`mp-${roomName}`);
  const id = 'bc:local';
  mp.addChannel(id, (encoded) => bc.postMessage({ from: nodeId, payload: encoded }), 0.7);
  bc.onmessage = (e) => {
    if (e.data?.from !== nodeId) mp.receive(e.data.payload, id);
  };
  return { id, close: () => bc.close() };
}

export function attachTrysteroChannel(mp, sendMp, peerId) {
  const id = `tracker:${peerId.slice(0, 8)}`;
  mp.addChannel(id, (encoded) => sendMp(encoded, peerId), 0.4);
  return id;
}

export async function attachRelayChannel(mp, url, nodeId, opts = {}) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const timeout = setTimeout(() => { try { ws.close(); } catch {} reject(new Error('timeout')); }, 5000);
    const id = `relay:${url.split('/')[2] || url}`;

    ws.onopen = () => {
      clearTimeout(timeout);
      ws.send(JSON.stringify({ type: 'hello', from: nodeId, caps: opts.caps || {} }));
      mp.addChannel(id, (encoded) => {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: 'mp', from: nodeId, to: opts.peerId || '*', payload: encoded }));
        }
      }, opts.priority ?? 0.6);
      resolve({ id, close: () => ws.close() });
    };

    ws.onmessage = (e) => {
      try {
        const m = JSON.parse(e.data);
        if (m.type === 'mp' && m.payload) mp.receive(m.payload, id);
      } catch {}
    };

    ws.onerror = () => { clearTimeout(timeout); reject(new Error('error')); };
  });
}

// ---------- Прямое P2P через ручную сигнализацию (offline/LAN) ----------
// Формат: base64(JSON({ sdp, type }))

const RTC_CFG = {
  // STUN нужен только для соединения через интернет. В LAN работает и без него.
  iceServers: [{ urls: 'stun:stun.l.google.com:19302' }],
};

export function waitIceComplete(pc, timeoutMs = 3000) {
  return new Promise(res => {
    if (pc.iceGatheringState === 'complete') return res();
    const check = () => {
      if (pc.iceGatheringState === 'complete') {
        pc.removeEventListener('icegatheringstatechange', check);
        res();
      }
    };
    pc.addEventListener('icegatheringstatechange', check);
    setTimeout(() => { pc.removeEventListener('icegatheringstatechange', check); res(); }, timeoutMs);
  });
}

function wireDC(dc, tag, onMessage) {
  dc.onmessage = (e) => onMessage(tag, e.data);
}

// Создаём offer (сторона A). Возвращает { payload, pc }.
// Оба канала (mp + mesh) шарятся в одном DC с тегами 'm' / 'h'.
export async function createManualOffer(nodeId) {
  const pc = new RTCPeerConnection(RTC_CFG);

  const dc = pc.createDataChannel('mesh', { ordered: false, maxRetransmits: 0 });
  dc.onopen = () => {};
  // Сохраняем DC снаружи — вернём через колбэк после открытия

  const offer = await pc.createOffer();
  await pc.setLocalDescription(offer);
  await waitIceComplete(pc);

  const payload = btoa(JSON.stringify({ ...pc.localDescription, from: nodeId }));
  return { payload, pc, dc };
}

// Принимаем offer (сторона B), создаём answer. Возвращает { payload, pc, dcPromise }.
export async function acceptManualOffer(b64) {
  const desc = JSON.parse(atob(b64));
  const fromId = desc.from || null;
  delete desc.from;

  const pc = new RTCPeerConnection(RTC_CFG);
  let dcPromiseResolve;
  const dcPromise = new Promise(r => { dcPromiseResolve = r; });

  pc.ondatachannel = (e) => {
    if (e.channel.label === 'mesh') dcPromiseResolve(e.channel);
  };

  await pc.setRemoteDescription(desc);
  const answer = await pc.createAnswer();
  await pc.setLocalDescription(answer);
  await waitIceComplete(pc);

  const payload = btoa(JSON.stringify({ ...pc.localDescription, from: fromId }));
  return { payload, pc, dcPromise };
}

// Финализируем (сторона A): B прислал answer
export async function finishManualOffer(pc, b64) {
  const desc = JSON.parse(atob(b64));
  delete desc.from;
  await pc.setRemoteDescription(desc);
}

// Раскодировать peer-id из payload (для отображения)
export function extractPeerId(b64) {
  try { return JSON.parse(atob(b64)).from || null; } catch { return null; }
}