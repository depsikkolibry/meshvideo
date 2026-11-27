// Что браузер позволяет узнать о среде — без запросов разрешений

export class Discovery {
  constructor() {
    this.state = {
      connection: null,
      publicIp: null,
      iceCandidates: [],
      battery: null,
      storage: null,
      online: navigator.onLine,
      capabilities: {
        webrtc: !!window.RTCPeerConnection,
        websocket: !!window.WebSocket,
        webtransport: !!window.WebTransport,
        bluetooth: !!navigator.bluetooth,
        getusermedia: !!navigator.mediaDevices?.getUserMedia,
        barcodeDetector: 'BarcodeDetector' in window,
        broadcastChannel: 'BroadcastChannel' in window,
        webCodecs: 'VideoEncoder' in window && 'VideoDecoder' in window,
      },
    };
    this.listeners = [];
  }

  onChange(fn) { this.listeners.push(fn); }
  _emit() { this.listeners.forEach(fn => fn(this.state)); }

  async init() {
    this._probeConnection();
    this._watchOnline();
    await Promise.all([
      this._probeBattery(),
      this._probeStorage(),
      this._probeIce(),
    ]);
    this._emit();
  }

  _probeConnection() {
    const c = navigator.connection || {};
    this.state.connection = {
      online: navigator.onLine,
      effectiveType: c.effectiveType || 'unknown',
      type: c.type || 'unknown',
      downlinkMbps: c.downlink ?? null,
      rttMs: c.rtt ?? null,
      saveData: c.saveData ?? false,
    };
    this._emit();
  }

  _watchOnline() {
    addEventListener('online', () => this._probeConnection());
    addEventListener('offline', () => this._probeConnection());
    navigator.connection?.addEventListener?.('change', () => this._probeConnection());
  }

  async _probeBattery() {
    try {
      const b = await navigator.getBattery?.();
      if (!b) return;
      const read = () => { this.state.battery = { level: b.level, charging: b.charging }; this._emit(); };
      b.addEventListener('levelchange', read);
      b.addEventListener('chargingchange', read);
      read();
    } catch {}
  }

  async _probeStorage() {
    try {
      const e = await navigator.storage.estimate();
      this.state.storage = { quota: e.quota, usage: e.usage };
      this._emit();
    } catch {}
  }

  async _probeIce() {
    try {
      const pc = new RTCPeerConnection({ iceServers: [{ urls: 'stun:stun.l.google.com:19302' }] });
      pc.createDataChannel('probe');
      const candidates = [];
      const done = new Promise(res => {
        pc.onicecandidate = e => {
          if (!e.candidate) return res();
          const raw = e.candidate.candidate;
          const ip = raw.match(/(\d{1,3}(?:\.\d{1,3}){3}|[0-9a-f:]{6,})/i)?.[0];
          if (ip) candidates.push({
            address: ip,
            type: (raw.match(/ typ (\w+)/) || [])[1] || 'host',
            protocol: e.candidate.protocol || 'udp',
          });
        };
      });
      await pc.setLocalDescription(await pc.createOffer());
      await Promise.race([done, new Promise(r => setTimeout(r, 3000))]);
      pc.close();
      this.state.iceCandidates = candidates;
      this.state.publicIp = candidates.find(c => c.type === 'srflx')?.address || null;
    } catch {}
    this._emit();
  }
}