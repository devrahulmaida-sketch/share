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

const RELAY_ONLY = /[?&]relay=1/.test(location.search);
const S = {
  ws: null,
  role: null,          // 'host' | 'guest'
  code: null,
  peers: new Map(),    // peerId -> { pc, ctrl, ready }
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
];
/* Free TURN relay (Metered free trial, 500 MB) used only when a direct connection is impossible. */
const TURN_USER = 'a43ed79cbff9e802977b70ef', TURN_PASS = 'RCPsJIDUBZT6C9g3';
for (const u of ['turn:global.relay.metered.ca:80', 'turn:global.relay.metered.ca:80?transport=tcp', 'turn:global.relay.metered.ca:443', 'turns:global.relay.metered.ca:443?transport=tcp'])
  DEFAULT_ICE.push({ urls: u, username: TURN_USER, credential: TURN_PASS });
S.hasTurn = true;
S.turnReady = Promise.resolve();
S.iceServers = DEFAULT_ICE;

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
function makeSignal() {
  const me = uid() + uid();
  const topic = (c) => `${NTFY}/beamshare-rm-${c}`;
  const sig = { readyState: 1, onmessage: null, myId: me };
  let code = null, es = null, hb = null, live = false;
  const known = new Set();
  const alive = new Set();
  let queue = Promise.resolve();
  const emit = (o) => setTimeout(() => sig.onmessage && sig.onmessage({ data: JSON.stringify(o) }), 0);
  const pub = (c, o) => {
    const body = JSON.stringify({ ...o, from: me });
    queue = queue.then(async () => {
      for (let i = 0; i < 6; i++) {
        try {
          const r = await fetch(topic(c), { method: 'POST', body });
          if (r.ok) return;
          await wait(r.status === 429 ? 2500 + i * 2000 : 800 * (i + 1));
        } catch { await wait(800 * (i + 1)); }
      }
    });
    return queue;
  };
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
  const stop = () => { clearInterval(hb); hb = null; if (es) es.close(); es = null; code = null; live = false; known.clear(); alive.clear(); };
  const ensure = (id) => { if (known.has(id)) return false; known.add(id); emit({ t: 'peer', id, initiator: me < id }); return true; };

  function onMsg(m) {
    if (m.t === 'here') { alive.add(m.from); return; }
    if (m.t === 'bye') { alive.delete(m.from); if (live && known.delete(m.from)) emit({ t: 'peer-left', id: m.from }); return; }
    if (!live) return;                      // still replaying history
    if (m.t === 'hello') { ensure(m.from); pub(code, { t: 'hi', to: m.from }); }
    else if (m.t === 'hi' && m.to === me) ensure(m.from);
    else if (m.t === 'sig' && m.to === me) emit({ t: 'sig', from: m.from, data: m.data });
  }
  const enter = (c) => {
    code = c; live = true;
    hb = setInterval(() => pub(c, { t: 'here' }), 15000);
    pub(c, { t: 'here' });
  };

  async function create() {
    for (let i = 0; i < 15; i++) {
      const c = String(Math.floor(100 + Math.random() * 900));
      alive.clear();
      const probe = open(c, '40s', onMsg);
      await wait(1500);
      probe.close();
      if (alive.size) continue;
      es = open(c, '', onMsg);
      enter(c);
      emit({ t: 'created', code: c });
      return;
    }
    emit({ t: 'error', msg: 'rooms full, try again' });
  }

  async function join(c) {
    if (code) return emit({ t: 'error', msg: 'already in a room' });
    code = c; live = false; alive.clear();
    es = open(c, '40s', onMsg);
    for (let i = 0; i < 20 && !alive.size; i++) await wait(150);
    if (!alive.size) { stop(); return emit({ t: 'error', msg: 'room nahi mila — code check karo' }); }
    await wait(400);
    live = true;
    hb = setInterval(() => pub(c, { t: 'here' }), 15000);
    emit({ t: 'joined', code: c });
    pub(c, { t: 'here' });
    pub(c, { t: 'hello' });
  }

  sig.send = (str) => {
    let m; try { m = JSON.parse(str); } catch { return; }
    if (m.t === 'create') create();
    else if (m.t === 'join') join(String(m.code || '').replace(/\D/g, '').slice(0, 3));
    else if (m.t === 'sig') { if (code && m.to) pub(code, { t: 'sig', to: m.to, data: m.data }); }
    else if (m.t === 'leave') { if (code) { pub(code, { t: 'bye' }); const c = code; stop(); } }
  };
  window.addEventListener('pagehide', () => { if (code) { try { navigator.sendBeacon(topic(code), JSON.stringify({ t: 'bye', from: me })); } catch {} } });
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
        break;
      case 'peer':
        Promise.race([S.turnReady, wait(3000)]).then(() => startPeer(m.id, m.initiator));
        toast('Naya device mil gaya — connecting…', 'info');
        break;
      case 'sig':
        onSignal(m.from, m.data);
        break;
      case 'peer-left':
        dropPeer(m.id);
        toast('Ek device disconnect ho gaya', 'bad');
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
  S.code = null; S.role = null; refreshState();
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
function setPeerState(state, text) {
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
    chip.querySelector('span').textContent = text || 'connecting…';
    them.classList.remove('on');
  } else if (state === 'failed') {
    chip.classList.add('wait');
    chip.querySelector('span').textContent = text || 'connect nahi hua';
    them.classList.remove('on');
    $('#roomHint').textContent = text || '';
  } else if (state === 'live') {
    chip.classList.add('live');
    const rt = [...S.peers.values()].some((p) => p.ready && p.route === 'relay');
    chip.querySelector('span').textContent = rt ? 'connected · relay' : 'connected · p2p';
    wire.classList.add('live');
    them.classList.add('on');
    $('#dzsub').textContent = 'ya click karke choose karo · multiple allowed';
    $('#roomHint').textContent = 'Connected 🎉 — files drop karo, doosre device pe turant aayengi.';
  }
  $('#dropzone').classList.toggle('armed', state === 'live');
  S.connected = state === 'live';
}

const sendSig = (to, data) => S.ws.send(JSON.stringify({ t: 'sig', to, data }));
const liveCount = () => [...S.peers.values()].filter((p) => p.ready).length;
function refreshState() {
  const n = liveCount();
  S.connected = n > 0;
  if (n > 0) setPeerState('live');
  else if (S.peers.size && [...S.peers.values()].every((p) => p.failed)) { /* keep failure text */ }
  else setPeerState(S.peers.size ? 'connecting' : 'waiting');
  $('#peername').textContent = n > 1 ? `${n} devices` : 'Peer';
}

async function routeOf(pc) {
  try {
    const stats = await pc.getStats();
    let pair; const cands = {};
    stats.forEach((r) => { if (r.type === 'local-candidate') cands[r.id] = r; if (r.type === 'candidate-pair' && r.nominated && r.state === 'succeeded') pair = r; });
    const l = pair && cands[pair.localCandidateId];
    return l ? (l.candidateType === 'relay' ? 'relay' : 'direct') : 'direct';
  } catch { return 'direct'; }
}

function startPeer(id, initiator) {
  if (S.peers.has(id)) return S.peers.get(id);
  const pc = new RTCPeerConnection({ iceServers: S.iceServers, bundlePolicy: 'max-bundle', iceTransportPolicy: RELAY_ONLY ? 'relay' : 'all' });
  const P = { id, pc, ctrl: null, ready: false, short: id.slice(0, 4) };
  S.peers.set(id, P);
  setPeerState('connecting');

  pc.oniceconnectionstatechange = () => {
    const st = pc.iceConnectionState;
    if (!P.ready && ['checking', 'new'].includes(st)) setPeerState('connecting', 'connecting… (network check ho raha hai)');
    if (st === 'failed') peerFailed(P);
  };
  pc.onconnectionstatechange = async () => {
    const st = pc.connectionState;
    if (st === 'connected') {
      clearTimeout(P.timer);
      P.route = await routeOf(pc);
      toast(P.route === 'relay' ? 'Connected (relay) 🚀' : 'Connected — ab file bhejo 🚀');
      refreshState();
    } else if (st === 'failed') {
      peerFailed(P);
    } else if (st === 'closed') {
      dropPeer(id);
    }
  };
  pc.ondatachannel = (e) => {
    if (e.channel.label === 'ctrl') attachCtrl(P, e.channel);
    else attachFileChannel(P, e.channel);
  };
  if (initiator) {
    attachCtrl(P, pc.createDataChannel('ctrl', { ordered: true }));
    pc.createOffer().then((o) => pc.setLocalDescription(o)).then(() => gathered(pc)).then(() => sendSig(id, { sdp: pc.localDescription }));
  }
  P.timer = setTimeout(() => { if (!P.ready) peerFailed(P); }, 25000);
  return P;
}

/* wait for ICE gathering to finish (non-trickle: one SDP with all candidates, so nothing is lost
   or rate limited on the signalling relay). Capped so a slow TURN never blocks pairing. */
function gathered(pc) {
  return new Promise((res) => {
    if (pc.iceGatheringState === 'complete') return res();
    const t = setTimeout(done, 5000);
    function done() { clearTimeout(t); pc.removeEventListener('icegatheringstatechange', chk); res(); }
    function chk() { if (pc.iceGatheringState === 'complete') done(); }
    pc.addEventListener('icegatheringstatechange', chk);
  });
}

function peerFailed(P) {
  if (!S.peers.has(P.id) || P.ready) return;
  const msg = S.hasTurn
    ? 'Connect nahi ho paya. Dono devices pe page reload karke dobara try karo.'
    : 'Connect nahi ho paya (network seedha connection nahi hone deta). Dono devices ko ek hi wifi pe try karo ya reload karo.';
  P.failed = true;
  setPeerState('failed', msg);
}

async function onSignal(from, data) {
  const P = S.peers.get(from) || startPeer(from, false);
  const pc = P.pc;
  try {
    if (data.sdp) {
      await pc.setRemoteDescription(data.sdp);
      if (data.sdp.type === 'offer') {
        const answer = await pc.createAnswer();
        await pc.setLocalDescription(answer);
        await gathered(pc);
        sendSig(from, { sdp: pc.localDescription });
      }
    } else if (data.candidate) {
      await pc.addIceCandidate(data.candidate).catch(() => {});
    }
    if (data.sdp) P.gotSdp = true;
  } catch (e) { console.warn('signal', e); }
}

function dropPeer(id) {
  const P = S.peers.get(id);
  if (!P) return;
  S.peers.delete(id);
  try { P.pc.close(); } catch {}
  refreshState();
}

function teardownPeer() {
  for (const id of [...S.peers.keys()]) { const P = S.peers.get(id); try { P.pc.close(); } catch {} }
  S.peers.clear();
  S.connected = false;
  S.sending.clear();
  S.incoming.clear();
}

function attachCtrl(P, ch) {
  P.ctrl = ch;
  ch.binaryType = 'arraybuffer';
  ch.onopen = () => { P.ready = true; P.failed = false; clearTimeout(P.timer); refreshState(); flushQueue(); };
  ch.onclose = () => { P.ready = false; refreshState(); };
  if (ch.readyState === 'open') { P.ready = true; refreshState(); flushQueue(); }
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
  if (!S.connected) return;
  const files = pendingFiles.splice(0);
  for (const f of files) queueSend(f);
}

function queueSend(file) {
  // send to every connected device (mesh)
  for (const P of S.peers.values()) if (P.ready) queueSendTo(P, file);
}

function queueSendTo(P, file) {
  const id = uid();
  const state = { id, P, file, sent: 0, started: performance.now(), lastT: performance.now(), lastBytes: 0, done: false };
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
    ch = st.P.pc.createDataChannel(`f-${id}`, { ordered: true });
  } catch (e) {
    return failXfer(st, 'channel error');
  }
  ch.binaryType = 'arraybuffer';
  ch.bufferedAmountLowThreshold = LOW_WATER;

  ch.onopen = async () => {
    const maxMsg = Math.max(SAFE_MSG, st.P.pc?.sctp?.maxMessageSize || 0);
    st.P.ctrl.send(JSON.stringify({ t: 'meta', id, name: file.name, size: file.size, type: file.type || 'application/octet-stream' }));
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
      st.P.ctrl.send(JSON.stringify({ t: 'end', id }));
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
  el.querySelector('.xfer-name').textContent = st.file.name + (S.peers.size > 1 ? ` → ${st.P.short}` : '');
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
function attachFileChannel(P, ch) {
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
