// WebCodecs VP9 с режимами: latency / balanced / quality

const MODES = {
  latency:  { width: 640,  height: 360, bitrate: 600_000,   framerate: 24, keyInterval: 15 },
  balanced: { width: 960,  height: 540, bitrate: 1_200_000, framerate: 30, keyInterval: 30 },
  quality:  { width: 1280, height: 720, bitrate: 2_000_000, framerate: 30, keyInterval: 60 },
};

export class VideoSender {
  constructor(mp, stream, mode = 'balanced') {
    this.mp = mp;
    this.stream = stream;
    this.mode = mode;
    this.frameId = 0;
    this.encoder = null;
    this.reader = null;
    this._running = false;
  }

  setMode(mode) {
    if (this.mode === mode) return;
    this.mode = mode;
    if (!this.encoder) return;
    // Переконфигурируем на лету
    const cfg = MODES[mode] || MODES.balanced;
    const track = this.stream.getVideoTracks()[0];
    const s = track?.getSettings() || {};
    this.encoder.configure({
      codec: 'vp09.00.10.08',
      width: Math.min(cfg.width, s.width || cfg.width),
      height: Math.min(cfg.height, s.height || cfg.height),
      bitrate: cfg.bitrate,
      framerate: cfg.framerate,
      latencyMode: 'realtime',
    });
  }

  async start() {
    if (!('VideoEncoder' in window)) throw new Error('WebCodecs не поддержан');
    const track = this.stream.getVideoTracks()[0];
    const s = track.getSettings();
    const cfg = MODES[this.mode] || MODES.balanced;

    this.encoder = new VideoEncoder({
      output: (chunk) => {
        const buf = new Uint8Array(chunk.byteLength);
        chunk.copyTo(buf);
        const out = new Uint8Array(1 + buf.length);
        out[0] = chunk.type === 'key' ? 1 : 0;
        out.set(buf, 1);
        this.mp.sendFrame(++this.frameId, out, chunk.type === 'key');
      },
      error: e => console.error('encoder', e),
    });

    this.encoder.configure({
      codec: 'vp09.00.10.08',
      width: Math.min(cfg.width, s.width || cfg.width),
      height: Math.min(cfg.height, s.height || cfg.height),
      bitrate: cfg.bitrate,
      framerate: cfg.framerate,
      latencyMode: 'realtime',
    });

    this._running = true;

    if ('MediaStreamTrackProcessor' in window) {
      const proc = new MediaStreamTrackProcessor({ track });
      this.reader = proc.readable.getReader();
      this._loopProcessor(cfg.keyInterval);
    } else {
      this._loopCanvas(track, cfg);
    }
  }

  async _loopProcessor(keyInterval) {
    while (this._running) {
      const { value, done } = await this.reader.read();
      if (done) break;
      try {
        this.encoder.encode(value, { keyFrame: this.frameId % keyInterval === 0 });
      } catch {}
      value.close();
    }
  }

  _loopCanvas(track, cfg) {
    const v = document.createElement('video');
    v.srcObject = new MediaStream([track]);
    v.muted = true; v.playsInline = true; v.play();
    const c = document.createElement('canvas');
    const ctx = c.getContext('2d', { alpha: false });
    const tick = () => {
      if (!this._running || !this.encoder || this.encoder.state !== 'configured') return;
      if (v.videoWidth) {
        c.width = Math.min(cfg.width, v.videoWidth);
        c.height = Math.min(cfg.height, v.videoHeight);
        ctx.drawImage(v, 0, 0, c.width, c.height);
        try {
          const frame = new VideoFrame(c, { timestamp: performance.now() * 1000 });
          this.encoder.encode(frame, { keyFrame: this.frameId % cfg.keyInterval === 0 });
          frame.close();
        } catch {}
      }
      requestAnimationFrame(tick);
    };
    v.onloadedmetadata = tick;
  }

  stop() {
    this._running = false;
    this.reader?.cancel().catch(() => {});
    if (this.encoder && this.encoder.state !== 'closed') this.encoder.close();
  }
}

export class VideoReceiver {
  constructor(mp, canvas) {
    this.mp = mp;
    this.canvas = canvas;
    this.ctx = canvas.getContext('2d');
    this.decoder = null;
    this.gotKey = false;
  }

  start() {
    if (!('VideoDecoder' in window)) throw new Error('WebCodecs не поддержан');
    this.decoder = new VideoDecoder({
      output: (frame) => {
        this.canvas.width = frame.displayWidth;
        this.canvas.height = frame.displayHeight;
        this.ctx.drawImage(frame, 0, 0);
        frame.close();
      },
      error: e => console.error('decoder', e),
    });
    this.decoder.configure({ codec: 'vp09.00.10.08' });

    this.mp.onFrame = ({ fid, data }) => {
      if (data.length < 2) return;
      const isKey = data[0] === 1;
      if (!isKey && !this.gotKey) return;
      if (isKey) this.gotKey = true;
      const ts = Math.round(fid * (1e6 / 30));
      try {
        this.decoder.decode(new EncodedVideoChunk({
          type: isKey ? 'key' : 'delta',
          timestamp: ts,
          data: data.subarray(1),
        }));
      } catch (e) { console.warn('decode', e); }
    };
    this.mp.onNack = (fid) => this.mp.handleNackFrame(fid);
  }

  stop() {
    if (this.decoder && this.decoder.state !== 'closed') this.decoder.close();
  }
}