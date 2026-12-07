/* beamshare client
 * ---------------------------------------------------------------
 * WebRTC DataChannel file transfer, tuned for speed:
 *  - one channel for control (meta/done/ack) + one per file (ordered, no retransmit stalls)
 *  - 256 KB chunks, up to 16 MB in flight, drained by bufferedamountlow
 *  - 64 KB SCTP max message size, receiver collects into blob
 */
const $ = (s) => document.querySelector(s);
const $$ = (s) => [...document.querySelectorAll(s)];

const CHUNK = 1024 * 1024;                      // read 1 MB at a time
// Chromium hard-caps a data channel's send queue at 16 MB — stay well under it.
const HIGH_WATER = 12 * 1024 * 1024;   // cap is 16 MB, keep 4 MB headroom
const LOW_WATER = 3 * 1024 * 1024;
const SAFE_MSG = 64 * 1024;                     // fallback SCTP max message size

const S = {
  ws: null,
  role: null,          // 'host' | 'guest'
  code: null,
  pc: null,
  ctrl: null,          // control data channel
  connected: false,
  iceServers: [],
  sending: new Map(),  // fileId -> transfer state
  incoming: new Map(), // fileId -> { chunks, received, size }
  recvBlobs: [],
  stats: { sentBytes: 0, recvBytes: 0, t0: 0 },
};

/* --------------------------------------------------------------- helpers */
const human = (n) => {
  if (n < 1024) return `${n} B`;
  const u = ['KB', 'MB', 'GB', 'TB'];
  let i = -1;
  do { n /= 1024; i++; } while (n >= 1024 && i < u.length - 1);
  return `${n.toFixed(n < 10 ? 1 : 0)} ${u[i]}`;
};
const iconFor = (type = '', name = '') => {
  const t = type.toLowerCase();
  const e = (name.split('.').pop() || '').toLowerCase();
  if (t.startsWith('image/')) return '🖼️';
  if (t.startsWith('video/')) return '🎬';
  if (t.startsWith('audio/')) return '🎵';
  if (t === 'application/pdf' || e === 'pdf') return '📄';
  if (['zip', 'rar', '7z', 'tar', 'gz'].includes(e)) return '🗜️';
  if (['doc', 'docx', 'txt', 'md'].includes(e)) return '📝';
  if (['xls', 'xlsx', 'csv'].includes(e)) return '📊';
  if (['ppt', 'pptx'].includes(e)) return '📽️';
  if (['apk', 'exe', 'dmg'].includes(e)) return '📦';
  return '📁';
};
const toast = (msg, kind = 'ok') => {
  const el = document.createElement('div');
  el.className = `toast ${kind === 'ok' ? '' : kind}`;
  el.textContent = msg;
  $('#toasts').appendChild(el);
  setTimeout(() => el.remove(), 3000);
};
const uid = () => Math.random().toString(36).slice(2, 10);

/* ------------------------------------------------------------------ boot */


/* ----------------------------------------------------------- code inputs */
const digits = $$('#codeinputs input');
digits.forEach((inp, i) => {
  inp.addEventListener('input', () => {
    inp.value = inp.value.replace(/\D/g, '').slice(-1);
    if (inp.value && i < digits.length - 1) digits[i + 1].focus();
    $('#joinBtn').disabled = getCode().length !== 3;
  });
  inp.addEventListener('keydown', (e) => {
    if (e.key === 'Backspace' && !inp.value && i > 0) digits[i - 1].focus();
    if (e.key === 'Enter' && getCode().length === 3) joinRoom();
  });
  inp.addEventListener('paste', (e) => {
    const txt = (e.clipboardData?.getData('text') || '').replace(/\D/g, '').slice(0, 3);
    if (!txt) return;
    e.preventDefault();
    [...txt].forEach((d, k) => { if (digits[k]) digits[k].value = d; });
    $('#joinBtn').disabled = txt.length !== 3;
    (digits[Math.min(txt.length, 3) - 1] || digits[0]).focus();
  });
});
const getCode = () => digits.map((d) => d.value).join('');

/* ------------------------------------------------------------- websocket */
/* Serverless signalling: ntfy.sh public pub/sub replaces the Node websocket server.
   Only SDP/ICE handshake text goes through it; file bytes stay peer-to-peer. */
const NTFY = 'https://ntfy.sh';
const DEFAULT_ICE = [
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun1.l.google.com:19302' },
  { urls: 'stun:stun.cloudflare.com:3478' },
  { urls: 'stun:openrelay.metered.ca:80' },
  { urls: 'turn:openrelay.metered.ca:80', username: 'openrelayproject', credential: 'openrelayproject' },
  { urls: 'turn:openrelay.metered.ca:443', username: 'openrelayproject', credential: 'openrelayproject' },
  { urls: 'turn:openrelay.metered.ca:443?transport=tcp', username: 'openrelayproject', credential: 'openrelayproject' },
];
S.iceServers = DEFAULT_ICE;

function makeSignal() {
  const me = uid() + uid();
  const topic = (c) => `${NTFY}/beamshare-rm-${c}`;
  const sig = { readyState: 1, onmessage: null, onopen: null, onclose: null };
  let code = null, role = null, es = null, hb = null, guestId = null, hostId = null, hostAlive = false;
  let queue = Promise.resolve();
  const emit = (o) => setTimeout(() => sig.onmessage && sig.onmessage({ data: JSON.stringify(o) }), 0);
  const pub = (c, o) => {
    const body = JSON.stringify({ ...o, from: me });
    queue = queue.then(() => fetch(topic(c), { method: 'POST', body }).catch(() => {}));
    return queue;
  };
  const closeES = () => { if (es) { es.close(); es = null; } };
  const open = (c, since, onm) => {
    const e = new EventSource(`${topic(c)}/sse${since ? `?since=${since}` : ''}`);
    e.onmessage = (ev) => {
      let d; try { d = JSON.parse(ev.data); } catch { return; }
      if (d.event !== 'message') return;
      let m; try { m = JSON.parse(d.message); } catch { return; }
      if (!m || m.from === me) return;
      onm(m);
    };
    return e;
  };
  const stop = () => { clearInterval(hb); hb = null; closeES(); code = null; role = null; guestId = null; hostId = null; hostAlive = false; };
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));

  async function create() {
    for (let i = 0; i < 15; i++) {
      const c = String(Math.floor(100 + Math.random() * 900));
      let taken = false;
      const probe = open(c, '40s', (m) => { if (m.t === 'host') taken = true; if (m.t === 'bye' && m.role === 'host') taken = false; });
      await wait(1500);
      probe.close();
      if (taken) continue;
      code = c; role = 'host';
      es = open(c, '', (m) => {
        if (m.t === 'guest') {
          if (!guestId || guestId === m.from) {
            guestId = m.from;
            pub(c, { t: 'accept', to: m.from });
            emit({ t: 'peer', role: 'guest', count: 2 });
          } else pub(c, { t: 'full', to: m.from });
        } else if (m.t === 'sig' && m.from === guestId) emit({ t: 'sig', data: m.data });
        else if (m.t === 'left' && m.from === guestId) { guestId = null; emit({ t: 'peer-left', count: 1 }); }
      });
      const beat = () => pub(c, { t: 'host' });
      beat(); hb = setInterval(beat, 15000);
      emit({ t: 'created', code: c });
      return;
    }
    emit({ t: 'error', msg: 'rooms full, try again' });
  }

  async function join(c) {
    if (code) return emit({ t: 'error', msg: 'already in a room' });
    code = c; role = 'guest'; hostAlive = false; hostId = null;
    let accepted = false, full = false;
    es = open(c, '40s', (m) => {
      if (m.t === 'host') { hostAlive = true; hostId = m.from; }
      else if (m.t === 'bye' && m.role === 'host') { if (m.from === hostId) hostAlive = false; if (accepted) emit({ t: 'peer-left', count: 1 }); }
      else if (m.to === me && m.t === 'accept') accepted = true;
      else if (m.to === me && m.t === 'full') full = true;
      else if (m.t === 'sig' && m.from === hostId && accepted) emit({ t: 'sig', data: m.data });
    });
    for (let i = 0; i < 20 && !hostAlive; i++) await wait(150);
    if (!hostAlive) { stop(); return emit({ t: 'error', msg: 'room nahi mila — code check karo' }); }
    await pub(c, { t: 'guest' });
    for (let i = 0; i < 30 && !accepted && !full; i++) await wait(150);
    if (full) { stop(); return emit({ t: 'error', msg: 'room full hai (2 devices max)' }); }
    if (!accepted) { stop(); return emit({ t: 'error', msg: 'host ne reply nahi diya — dobara try karo' }); }
    emit({ t: 'joined', code: c, peer: 'host' });
  }

  sig.send = (str) => {
    let m; try { m = JSON.parse(str); } catch { return; }
    if (m.t === 'create') create();
    else if (m.t === 'join') join(String(m.code || '').replace(/\D/g, '').slice(0, 3));
    else if (m.t === 'sig') { if (code) pub(code, { t: 'sig', data: m.data }); }
    else if (m.t === 'leave') {
      if (code) { const c = code; pub(c, role === 'host' ? { t: 'bye', role: 'host' } : { t: 'left' }); stop(); }
    }
  };
  window.addEventListener('pagehide', () => { if (code) { try { navigator.sendBeacon(topic(code), JSON.stringify({ t: role === 'host' ? 'bye' : 'left', role, from: me })); } catch {} } });
  return sig;
}

function connectWS() {
  const ws = makeSignal();
  S.ws = ws;
  const pill = $('#netpill');
  pill.classList.remove('on', 'off');
  pill.classList.add('on');
  pill.querySelector('span').textContent = 'signalling live';
  ws.onerror = () => {};
  ws.onmessage = (ev) => {
    let m; try { m = JSON.parse(ev.data); } catch { return; }
    switch (m.t) {
      case 'created':
        S.role = 'host';
        enterRoom(m.code, 'host');
        toast('Room ban gaya — code share karo', 'info');
        break;
      case 'joined':
        S.role = 'guest';
        enterRoom(m.code, 'guest');
        startPeer(true);           // guest is the polite peer → makes the offer
        break;
      case 'peer':
        setPeerState('connecting');
        if (S.role === 'host') startPeer(false);
        toast('Doosra device mil gaya — connecting…', 'info');
        break;
      case 'sig':
        onSignal(m.data);
        break;
      case 'peer-left':
        setPeerState('waiting');
        toast('Peer disconnect ho gaya', 'bad');
        break;
      case 'error':
        toast(m.msg || 'error', 'bad');
        resetJoin();
        break;
    }
  };
}
connectWS();

/* -------------------------------------------------------------- lobby UI */
$('#createBtn').addEventListener('click', () => {
  if (!S.ws || S.ws.readyState !== 1) return toast('Server se connect nahi hua', 'bad');
  S.ws.send(JSON.stringify({ t: 'create' }));
});
$('#joinBtn').addEventListener('click', joinRoom);
function joinRoom() {
  const code = getCode();
  if (code.length !== 3) return toast('3 digit ka code daalo', 'bad');
  if (!S.ws || S.ws.readyState !== 1) return toast('Server se connect nahi hua', 'bad');
  S.ws.send(JSON.stringify({ t: 'join', code }));
}
function resetJoin() { digits.forEach((d) => (d.value = '')); $('#joinBtn').disabled = true; digits[0].focus(); }

function enterRoom(code, role) {
  S.code = code;
  $('#lobby').hidden = true;
  $('#room').hidden = false;
  $('#bigcode').textContent = code;
  $('#roleTag').textContent = role === 'host' ? 'host · room' : 'guest · joined';
  $('#peername').textContent = 'Peer';
  setPeerState('waiting');
  if (history.replaceState) history.replaceState({}, '', `/?room=${code}`);
  if (role === 'host') toast(`Code: ${code}`, 'info');
}

$('#bigcode').addEventListener('click', async () => {
  try { await navigator.clipboard.writeText(S.code); toast(`Code ${S.code} copy ho gaya`); } catch { toast(`Code: ${S.code}`, 'info'); }
});
$('#copyCode').addEventListener('click', async () => {
  const txt = `${location.origin}/?room=${S.code}`;
  try { await navigator.clipboard.writeText(txt); toast('Link copy ho gaya'); } catch { toast(`Code: ${S.code}`, 'info'); }
});
$('#leaveBtn').addEventListener('click', () => {
  try { S.ws.send(JSON.stringify({ t: 'leave' })); } catch {}
  teardownPeer();
  $('#room').hidden = true;
  $('#lobby').hidden = false;
  $('#xfersCard').hidden = true;
  $('#recvCard').hidden = true;
  history.replaceState({}, '', '/');
  S.code = null; S.role = null;
  resetJoin();
});

/* prefill from ?room=123 */
{
  const r = new URLSearchParams(location.search).get('room');
  if (r && /^\d{3}$/.test(r)) {
    [...r].forEach((d, i) => (digits[i].value = d));
    $('#joinBtn').disabled = false;
    toast('Code aa gaya — Join dabao', 'info');
  }
}

/* --------------------------------------------------------------- WebRTC */
function setPeerState(state) {
  const chip = $('#statechip');
  const wire = $('#wire');
  const them = $('.peer.them');
  chip.className = 'statechip';
  if (state === 'waiting') {
    chip.classList.add('wait');
    chip.querySelector('span').textContent = 'waiting for peer…';
    wire.classList.remove('live');
    them.classList.remove('on');
    $('#dzsub').textContent = 'peer connect hone ka wait karo…';
    $('#roomHint').textContent = 'Doosre device pe ye code daalo — connect hote hi transfer shuru kar sakte ho.';
  } else if (state === 'connecting') {
    chip.classList.add('wait');
    chip.querySelector('span').textContent = 'connecting…';
    them.classList.remove('on');
  } else if (state === 'live') {
    chip.classList.add('live');
    chip.querySelector('span').textContent = 'connected · p2p';
    wire.classList.add('live');
    them.classList.add('on');
    $('#dzsub').textContent = 'ya click karke choose karo · multiple allowed';
    $('#roomHint').textContent = 'Connected 🎉 — files drop karo, doosre device pe turant aayengi.';
  }
  $('#dropzone').classList.toggle('armed', state === 'live');
  S.connected = state === 'live';
}

function startPeer(initiator) {
  teardownPeer();
  const pc = new RTCPeerConnection({ iceServers: S.iceServers, bundlePolicy: 'max-bundle' });
  S.pc = pc;

  pc.onicecandidate = (e) => {
    if (e.candidate) S.ws.send(JSON.stringify({ t: 'sig', data: { candidate: e.candidate } }));
  };
  pc.onconnectionstatechange = () => {
    const st = pc.connectionState;
    if (st === 'connected') {
      setPeerState('live');
      toast('Connected — ab file bhejo 🚀');
      flushQueue();
    } else if (['failed', 'disconnected', 'closed'].includes(st)) {
      if (st === 'failed') {
        setPeerState('waiting');
        toast('Connection fail — dono device same Wi-Fi pe try karo', 'bad');
      }
    }
  };

  if (initiator) {
    const ctrl = pc.createDataChannel('ctrl', { ordered: true });
    attachCtrl(ctrl);
    pc.createOffer().then((o) => pc.setLocalDescription(o)).then(() => {
      S.ws.send(JSON.stringify({ t: 'sig', data: { sdp: pc.localDescription } }));
    });
  }
  pc.ondatachannel = (e) => {
    if (e.channel.label === 'ctrl') attachCtrl(e.channel);
    else attachFileChannel(e.channel);
  };
}

async function onSignal(data) {
  if (!S.pc) {
    // host may receive an offer before it started its peer — start as non-initiator
    if (data.sdp && data.sdp.type === 'offer' && S.role === 'host') startPeer(false);
  }
  const pc = S.pc;
  if (!pc) return;
  try {
    if (data.sdp) {
      await pc.setRemoteDescription(data.sdp);
      if (data.sdp.type === 'offer') {
        const answer = await pc.createAnswer();
        await pc.setLocalDescription(answer);
        S.ws.send(JSON.stringify({ t: 'sig', data: { sdp: pc.localDescription } }));
      }
    } else if (data.candidate) {
      await pc.addIceCandidate(data.candidate).catch(() => {});
    }
  } catch (e) { console.warn('signal', e); }
}

function teardownPeer() {
  S.connected = false;
  S.sending.clear();
  S.incoming.clear();
  try { S.pc?.close(); } catch {}
  S.pc = null;
  S.ctrl = null;
}

function attachCtrl(ch) {
  S.ctrl = ch;
  ch.binaryType = 'arraybuffer';
  ch.onopen = () => { setPeerState('live'); flushQueue(); };
  ch.onclose = () => setPeerState('waiting');
  ch.onmessage = (ev) => {
    let m; try { m = JSON.parse(ev.data); } catch { return; }
    if (m.t === 'meta') {
      // mutate in place: the file channel already holds a reference to this record
      const rec = S.incoming.get(m.id) || { chunks: [], received: 0 };
      rec.name = m.name; rec.size = m.size; rec.type = m.type;
      S.incoming.set(m.id, rec);
      addIncomingRow(m.id, m.name, m.size, m.type);
      maybeFinalize(m.id);
    } else if (m.t === 'end') {
      const rec = S.incoming.get(m.id);
      if (rec) rec.endSeen = true;
    } else if (m.t === 'accept') {
      /* receiver ready → sender was already streaming */
    }
  };
}

/* ---------------------------------------------------------- send pipeline */
let pendingFiles = [];
function flushQueue() {
  if (!S.connected || !S.ctrl) return;
  const files = pendingFiles.splice(0);
  for (const f of files) queueSend(f);
}

function queueSend(file) {
  const id = uid();
  const state = { id, file, sent: 0, started: performance.now(), lastT: performance.now(), lastBytes: 0, done: false };
  S.sending.set(id, state);
  addXferRow(state);
  pump(id);
}

async function pump(id) {
  const st = S.sending.get(id);
  if (!st) return;
  const { file } = st;

  let ch;
  try {
    ch = S.pc.createDataChannel(`f-${id}`, { ordered: true });
  } catch (e) {
    return failXfer(st, 'channel error');
  }
  ch.binaryType = 'arraybuffer';
  ch.bufferedAmountLowThreshold = LOW_WATER;

  ch.onopen = async () => {
    const maxMsg = Math.max(SAFE_MSG, S.pc?.sctp?.maxMessageSize || 0);
    S.ctrl.send(JSON.stringify({ t: 'meta', id, name: file.name, size: file.size, type: file.type || 'application/octet-stream' }));
    let offset = 0;
    try {
      while (offset < file.size) {
        if (ch.readyState !== 'open') throw new Error('channel closed');
        await drain(ch);
        const slice = file.slice(offset, Math.min(offset + CHUNK, file.size));
        const buf = await slice.arrayBuffer();
        // never exceed the peer's SCTP max message size
        for (let p = 0; p < buf.byteLength; p += maxMsg) {
          const len = Math.min(maxMsg, buf.byteLength - p);
          // zero-copy view — slicing would duplicate every byte we send
          const piece = p === 0 && len === buf.byteLength ? buf : new Uint8Array(buf, p, len);
          await sendWithBackpressure(ch, piece);
        }
        offset += buf.byteLength;
        st.sent = offset;
        updateXfer(st);
      }
      S.ctrl.send(JSON.stringify({ t: 'end', id }));
      st.done = true;
      markXferDone(st);
      S.stats.sentBytes += file.size;
    } catch (e) {
      failXfer(st, e.message || 'send failed');
    } finally {
      // give the SCTP buffer a moment to flush, then close: the receiver
      // finalizes the blob on channel close, so ordering is guaranteed.
      const waitDrain = setInterval(() => {
        if (ch.bufferedAmount === 0 || ch.readyState !== 'open') {
          clearInterval(waitDrain);
          try { ch.close(); } catch {}
        }
      }, 60);
      setTimeout(() => { clearInterval(waitDrain); try { ch.close(); } catch {} }, 20000);
    }
  };
}

/* wait until the channel's send queue has room (never hangs: 250ms poll fallback) */
function drain(ch) {
  if (ch.bufferedAmount <= HIGH_WATER) return Promise.resolve();
  return new Promise((res) => {
    const done = () => { ch.removeEventListener('bufferedamountlow', done); clearTimeout(t); res(); };
    const t = setTimeout(done, 250);
    ch.addEventListener('bufferedamountlow', done);
  });
}

/* send one SCTP message — waits for room, retries the queue-full error,
   and NEVER drops a piece (a dropped piece = corrupt file). */
async function sendWithBackpressure(ch, piece) {
  for (let tries = 0; tries < 4000; tries++) {
    if (ch.readyState !== 'open') throw new Error('channel closed');
    if (ch.bufferedAmount > HIGH_WATER) { await drain(ch); continue; }
    try {
      ch.send(piece);
      return;
    } catch (e) {
      if (!/queue is full|still in use|not open/i.test(e.message)) throw e;
      await drain(ch);
    }
  }
  throw new Error('send queue stuck');
}

function addXferRow(st) {
  $('#xfersCard').hidden = false;
  const el = document.createElement('div');
  el.className = 'xfer';
  el.id = `x-${st.id}`;
  el.innerHTML = `
    <div class="xfer-top">
      <span class="xfer-ico">${iconFor(st.file.type, st.file.name)}</span>
      <span class="xfer-name"></span>
      <span class="xfer-state">0%</span>
    </div>
    <div class="bar"><i></i></div>
    <div class="xfer-meta"><span class="speed">connecting…</span><span class="size"></span></div>`;
  el.querySelector('.xfer-name').textContent = st.file.name;
  el.querySelector('.size').textContent = human(st.file.size);
  $('#xfers').prepend(el);
}

function updateXfer(st) {
  const el = document.getElementById(`x-${st.id}`);
  if (!el) return;
  const pct = Math.min(100, (st.sent / st.file.size) * 100);
  el.querySelector('.bar > i').style.width = `${pct.toFixed(1)}%`;
  el.querySelector('.xfer-state').textContent = `${pct.toFixed(pct < 10 ? 1 : 0)}%`;
  const now = performance.now();
  if (now - st.lastT > 400) {
    const bps = ((st.sent - st.lastBytes) / (now - st.lastT)) * 1000;
    const eta = bps > 0 ? (st.file.size - st.sent) / bps : 0;
    el.querySelector('.speed').textContent = `${human(bps)}/s · ${eta > 60 ? `${Math.ceil(eta / 60)}m` : `${Math.ceil(eta)}s`} left`;
    st.lastT = now; st.lastBytes = st.sent;
    rollTotalSpeed();
  }
}

function rollTotalSpeed() {
  let bps = 0;
  for (const st of S.sending.values()) {
    if (st.done) continue;
    const dt = (performance.now() - st.lastT) / 1000 || 1;
    bps += Math.max(0, (st.sent - st.lastBytes) / dt);
  }
  $('#totalSpeed').textContent = bps > 0 ? `${human(bps)}/s total` : '';
}

function markXferDone(st) {
  const el = document.getElementById(`x-${st.id}`);
  if (!el) return;
  el.classList.add('done');
  el.querySelector('.bar > i').style.width = '100%';
  el.querySelector('.xfer-state').textContent = '✓ sent';
  const secs = (performance.now() - st.started) / 1000;
  el.querySelector('.speed').textContent = `${(st.file.size / 1048576 / Math.max(secs, 0.001)).toFixed(1)} MB/s avg`;
  toast(`${st.file.name} bhej diya ✅`);
}

function failXfer(st, msg) {
  const el = document.getElementById(`x-${st.id}`);
  if (el) {
    el.classList.add('err');
    el.querySelector('.xfer-state').textContent = '✕ failed';
    el.querySelector('.speed').textContent = msg;
  }
  toast(`Fail: ${st.file.name}`, 'bad');
}

/* ------------------------------------------------------- receive pipeline */
function attachFileChannel(ch) {
  // channel label is `f-<id>`, so every chunk is tied to exactly one file
  const id = (ch.label || '').replace(/^f-/, '');
  let rec = S.incoming.get(id);
  if (!rec) {
    rec = { name: 'file', size: 0, type: '', chunks: [], received: 0, channelClosed: false };
    S.incoming.set(id, rec);
  }
  rec.ch = ch;

  ch.binaryType = 'arraybuffer';
  ch.onmessage = (ev) => {
    if (typeof ev.data === 'string') return;
    const buf = ev.data;
    rec.chunks.push(buf);
    rec.received += buf.byteLength;
    rec.lastT ??= performance.now();
    rec.lastBytes ??= 0;
    const now = performance.now();
    if (now - rec.lastT > 350) {
      const rowEl = document.getElementById(`r-${id}`);
      if (rowEl && rec.size) {
        const pct = Math.min(100, (rec.received / rec.size) * 100);
        rowEl.querySelector('.bar > i').style.width = `${pct.toFixed(1)}%`;
        rowEl.querySelector('.xfer-state').textContent = `${pct.toFixed(0)}%`;
        const bps = ((rec.received - rec.lastBytes) / (now - rec.lastT)) * 1000;
        rowEl.querySelector('.speed').textContent = `${human(rec.received)} / ${human(rec.size)} · ${human(bps)}/s`;
      }
      rec.lastT = now; rec.lastBytes = rec.received;
    }
  };
  ch.onclose = () => {
    rec.channelClosed = true;
    maybeFinalize(id);
  };
}

/* blob banao jab (a) channel band ho chuka ho aur (b) meta aa chuka ho */
function maybeFinalize(id) {
  const rec = S.incoming.get(id);
  if (!rec || rec.finalized) return;
  if (!rec.channelClosed || !rec.size) return;
  finishIncoming(id);
}

function addIncomingRow(id, name, size, type) {
  $('#recvCard').hidden = false;
  let el = document.getElementById(`r-${id}`);
  if (!el) {
    el = document.createElement('div');
    el.className = 'xfer';
    el.id = `r-${id}`;
    el.innerHTML = `
      <div class="xfer-top">
        <span class="xfer-ico">${iconFor(type, name)}</span>
        <span class="xfer-name"></span>
        <span class="xfer-state">receiving…</span>
      </div>
      <div class="bar"><i></i></div>
      <div class="xfer-meta"><span class="speed">waiting for data…</span><span class="size"></span></div>`;
    el.querySelector('.xfer-name').textContent = name;
    el.querySelector('.size').textContent = human(size);
    $('#xfers').prepend(el);
  }
}

function finishIncoming(id) {
  const rec = S.incoming.get(id);
  if (!rec || rec.finalized) return;
  rec.finalized = true;
  const blob = new Blob(rec.chunks, { type: rec.type || 'application/octet-stream' });
  const url = URL.createObjectURL(blob);
  S.recvBlobs.push({ name: rec.name, url, size: blob.size });
  S.stats.recvBytes += blob.size;

  const rowEl = document.getElementById(`r-${id}`);
  if (rowEl) {
    rowEl.classList.add('done');
    rowEl.querySelector('.bar > i').style.width = '100%';
    rowEl.querySelector('.xfer-state').textContent = '✓ received';
    rowEl.querySelector('.speed').textContent = human(blob.size);
  }

  const el = document.createElement('div');
  el.className = 'ritem';
  el.innerHTML = `<span>${iconFor(rec.type, rec.name)}</span><span class="nm"></span>
    <a class="btn" download>⬇ Save</a>`;
  el.querySelector('.nm').textContent = rec.name;
  const a = el.querySelector('a');
  a.href = url;
  a.download = rec.name;
  $('#recv').prepend(el);
  $('#recvCount').textContent = `${S.recvBlobs.length} file${S.recvBlobs.length > 1 ? 's' : ''} · ${human(S.stats.recvBytes)}`;
  toast(`${rec.name} aa gaya — Save dabao`);
}

/* ------------------------------------------------------------- dropzone */
const dz = $('#dropzone');
const picker = $('#picker');
dz.addEventListener('click', () => picker.click());
dz.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); picker.click(); } });
picker.addEventListener('change', () => { handleFiles([...picker.files]); picker.value = ''; });
['dragenter', 'dragover'].forEach((ev) => dz.addEventListener(ev, (e) => { e.preventDefault(); dz.classList.add('over'); }));
['dragleave', 'drop'].forEach((ev) => dz.addEventListener(ev, (e) => { e.preventDefault(); dz.classList.remove('over'); }));
dz.addEventListener('drop', (e) => { if (e.dataTransfer?.files?.length) handleFiles([...e.dataTransfer.files]); });
window.addEventListener('dragover', (e) => e.preventDefault());
window.addEventListener('drop', (e) => {
  if (e.target.closest('#dropzone')) return;
  e.preventDefault();
  if (e.dataTransfer?.files?.length && S.code) handleFiles([...e.dataTransfer.files]);
});

function handleFiles(files) {
  if (!files.length) return;
  if (!S.connected) {
    toast('Pehle peer connect hone do — code share karo', 'bad');
    return;
  }
  pendingFiles.push(...files);
  flushQueue();
}

/* expose a little debug handle */
window.__beam = S;
