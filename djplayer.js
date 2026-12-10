// VirtualDJ on air, listener side: Opus packets arrive over /api/dj and are decoded with WebCodecs,
// then scheduled on the Web Audio clock. Shared by the public page and the admin monitor.
// opts: getCtx() -> AudioContext, shouldRun() -> keep the socket connected, onChange(on) -> stream started or stopped.
function createDjPlayer(opts) {
    const p = { on: false, supported: 'AudioDecoder' in window && 'EncodedAudioChunk' in window };
    let ws = null, dec = null, gain = null, next = 0, ts = 0, cfg = { rate: 48000, channels: 2 }, ducked = false;
    function stopDecoder() {
        try { dec && dec.state !== 'closed' && dec.close(); } catch (e) {}
        try { gain && gain.disconnect(); } catch (e) {}
        dec = gain = null; next = 0;
    }
    function startDecoder() {
        const ctx = opts.getCtx();
        stopDecoder();
        if (!ctx || !p.supported) return;
        gain = ctx.createGain(); gain.gain.value = ducked ? 0.2 : 1; gain.connect(ctx.destination);
        dec = new AudioDecoder({
            output: (ad) => {
                try {
                    const n = ad.numberOfFrames, ch = ad.numberOfChannels, buf = ctx.createBuffer(ch, n, ad.sampleRate);
                    for (let c = 0; c < ch; c++) { const a = new Float32Array(n); ad.copyTo(a, { planeIndex: c, format: 'f32-planar' }); buf.copyToChannel(a, c); }
                    const src = ctx.createBufferSource(); src.buffer = buf; src.connect(gain);
                    const now = ctx.currentTime;
                    if (next < now + 0.02 || next > now + 1.5) next = now + 0.3; // jitter buffer, and resync after a stall
                    src.start(next); next += buf.duration;
                } finally { ad.close(); }
            },
            error: () => {}
        });
        dec.configure({ codec: 'opus', sampleRate: cfg.rate, numberOfChannels: cfg.channels });
    }
    function set(on) { if (p.on === on) return; p.on = on; if (on) startDecoder(); else stopDecoder(); opts.onChange(on); }
    p.connect = () => {
        if (ws && ws.readyState <= 1) return;
        const sock = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/api/dj');
        sock.binaryType = 'arraybuffer'; ws = sock;
        sock.onmessage = (e) => {
            if (typeof e.data === 'string') {
                try { const m = JSON.parse(e.data); cfg = { rate: m.rate || 48000, channels: m.channels || 2 }; set(m.type === 'start'); if (m.type === 'start') startDecoder(); } catch (x) {}
                return;
            }
            if (!p.on || !dec || dec.state !== 'configured') return;
            try { dec.decode(new EncodedAudioChunk({ type: 'key', timestamp: (ts += 20000), data: e.data })); } catch (x) {}
        };
        sock.onclose = () => { set(false); if (ws === sock) { ws = null; if (opts.shouldRun()) setTimeout(p.connect, 3000); } };
    };
    p.disconnect = () => { const s = ws; ws = null; set(false); try { s && s.close(); } catch (e) {} };
    p.duck = (d) => { ducked = d; if (gain) gain.gain.value = d ? 0.2 : 1; }; // the host's microphone lowers the music
    return p;
}
