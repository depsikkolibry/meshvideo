// Packet-level multipath bonding с режимами и адаптивной избыточностью

const MAX_PAYLOAD = 900;
const DEDUP_WINDOW = 16384;
const NACK_TIMEOUT = 120;
const FEC_K = 4;

export class MultipathBonding {
  constructor(opts = {}) {
    this.channels = new Map();
    this.mode = opts.mode ?? 'balanced'; // 'latency' | 'balanced' | 'quality'
    this.maxPayload = opts.maxPayload ?? MAX_PAYLOAD;
    this.txSeq = 0;
    this.txLog = [];
    this.rxSeen = new Set();
    this.rxFrames = new Map();
    this.onFrame = null;
    this.onNack = null;
    this.onStats = null;
    this.onChannelUpdate = null;
    this.stats = { tx: 0, txFec: 0, rx: 0, rxDup: 0, rxRecovered: 0, nacks: 0 };
    this._t1 = setInterval(() => this.onStats?.(this.stats), 1000);
    this._t2 = setInterval(() => this._flushNacks(), 120);
  }

  destroy() {
    clearInterval(this._t1);
    clearInterval(this._t2);
    this.channels.clear();
  }

  setMode(mode) { this.mode = mode; }

  addChannel(id, sendFn, priority = 1) {
    this.channels.set(id, { id, send: sendFn, priority, sent: 0, rtt: 100, loss: 0 });
  }
  removeChannel(id) { this.channels.delete(id); }

  _redundancyFor(isKey) {
    if (this.mode === 'latency')  return isKey ? 3 : 1;
    if (this.mode === 'quality')  return 3;
    return 2; // balanced
  }

  _useFec(isKey) {
    if (this.mode === 'latency')  return isKey; // FEC только для keyframe
    return true;
  }

  sendFrame(fid, bytes, isKey = false) {
    const n = Math.max(1, Math.ceil(bytes.length / this.maxPayload));
    const dataPkts = [];
    for (let i = 0; i < n; i++) {
      dataPkts.push({
        seq: ++this.txSeq, fid, idx: i, total: n, kind: 'data',
        data: bytes.subarray(i * this.maxPayload, (i + 1) * this.maxPayload),
      });
    }

    const fecPkts = [];
    if (this._useFec(isKey)) {
      for (let g = 0; g + FEC_K <= dataPkts.length; g += FEC_K) {
        const group = dataPkts.slice(g, g + FEC_K);
        const xor = new Uint8Array(this.maxPayload);
        for (const p of group) for (let i = 0; i < p.data.length; i++) xor[i] ^= p.data[i];
        fecPkts.push({
          seq: ++this.txSeq, fid, idx: -1, total: n, kind: 'fec',
          seqs: group.map(p => p.seq), idxs: group.map(p => p.idx), data: xor,
        });
      }
    }

    const all = [...dataPkts, ...fecPkts];
    this.txLog.push(...all);
    if (this.txLog.length > 4096) this.txLog.splice(0, this.txLog.length - 4096);

    const red = this._redundancyFor(isKey);
    for (const pkt of all) {
      const targets = this._pick(red);
      for (const ch of targets) this._tx(ch, pkt);
    }
  }

  _pick(n) {
    const list = [...this.channels.values()];
    if (!list.length) return [];
    list.sort((a, b) => this._score(b) - this._score(a));
    return list.slice(0, Math.min(n, list.length));
  }
  _score(c) { return c.priority * (1 - c.loss) / Math.max(0.05, c.rtt / 100); }

  _tx(ch, pkt) {
    try {
      ch.send(this._enc(pkt));
      ch.sent++;
      this.stats.tx++;
      if (pkt.kind === 'fec') this.stats.txFec++;
    } catch {
      ch.loss = Math.min(0.95, ch.loss + 0.05);
      this.onChannelUpdate?.(ch.id, { loss: ch.loss });
    }
  }

  _enc(pkt) {
    return JSON.stringify({
      s: pkt.seq, f: pkt.fid, i: pkt.idx, t: pkt.total, k: pkt.kind,
      q: pkt.seqs || null, x: pkt.idxs || null,
      d: btoa(String.fromCharCode(...pkt.data)),
    });
  }

  _dec(raw) {
    let o;
    try { o = JSON.parse(raw); } catch { return null; }
    if (typeof o.s !== 'number' || typeof o.f !== 'number') return null;
    return {
      seq: o.s, fid: o.f, idx: o.i, total: o.t, kind: o.k,
      seqs: o.q, idxs: o.x,
      data: Uint8Array.from(atob(o.d), c => c.charCodeAt(0)),
    };
  }

  receive(raw, channelId) {
    const pkt = this._dec(raw);
    if (!pkt) return;
    if (this.rxSeen.has(pkt.seq)) { this.stats.rxDup++; return; }
    this.rxSeen.add(pkt.seq);
    if (this.rxSeen.size > DEDUP_WINDOW) {
      const arr = [...this.rxSeen];
      this.rxSeen = new Set(arr.slice(-DEDUP_WINDOW / 2));
    }
    this.stats.rx++;

    let fb = this.rxFrames.get(pkt.fid);
    if (!fb) {
      fb = { chunks: new Map(), total: pkt.total, parities: new Map(), firstSeen: Date.now() };
      this.rxFrames.set(pkt.fid, fb);
    }

    if (pkt.kind === 'data') {
      if (!fb.chunks.has(pkt.idx)) fb.chunks.set(pkt.idx, pkt.data);
    } else if (pkt.kind === 'fec') {
      fb.parities.set(pkt.seqs.join(','), pkt);
      this._tryFec(fb);
    }
    this._tryAssemble(pkt.fid, fb);
  }

  _tryFec(fb) {
    for (const [key, p] of fb.parities) {
      let miss = -1, present = 0, ambiguous = false;
      for (let i = 0; i < p.idxs.length; i++) {
        if (fb.chunks.has(p.idxs[i])) present++;
        else if (miss === -1) miss = i;
        else { ambiguous = true; break; }
      }
      if (ambiguous || present !== p.idxs.length - 1 || miss === -1) continue;
      const rec = new Uint8Array(p.data);
      for (let i = 0; i < p.idxs.length; i++) {
        if (i === miss) continue;
        const c = fb.chunks.get(p.idxs[i]);
        if (c) for (let j = 0; j < c.length; j++) rec[j] ^= c[j];
      }
      fb.chunks.set(p.idxs[miss], rec);
      fb.parities.delete(key);
      this.stats.rxRecovered++;
    }
  }

  _tryAssemble(fid, fb) {
    for (let i = 0; i < fb.total; i++) if (!fb.chunks.has(i)) return;
    const parts = [];
    for (let i = 0; i < fb.total; i++) parts.push(fb.chunks.get(i));
    const total = parts.reduce((a, p) => a + p.length, 0);
    const out = new Uint8Array(total);
    let off = 0;
    for (const p of parts) { out.set(p, off); off += p.length; }
    this.rxFrames.delete(fid);
    this.onFrame?.({ fid, data: out });
  }

  _flushNacks() {
    if (!this.onNack) return;
    const now = Date.now();
    for (const [fid, fb] of this.rxFrames) {
      if (now - fb.firstSeen > NACK_TIMEOUT && fb.chunks.size < fb.total) {
        this.onNack(fid);
        this.stats.nacks++;
        fb.firstSeen = now;
      }
    }
  }

  handleNackFrame(fid) {
    const pkts = this.txLog.filter(p => p.fid === fid);
    if (!pkts.length) return;
    for (const pkt of pkts) {
      const targets = this._pick(this._redundancyFor(pkt.kind !== 'fec'));
      for (const ch of targets) this._tx(ch, pkt);
    }
  }
}