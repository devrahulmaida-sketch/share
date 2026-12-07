/* Rahul Share client
 * WhatsApp-style room chat + file transfer over WebRTC DataChannels (full mesh).
 * Signalling: ntfy.sh (handshake text only). Chat text and file bytes go device to device,
 * or through a TURN relay when a direct path is impossible.
 */
const $ = (s) => document.querySelector(s);
const $$ = (s) => [...document.querySelectorAll(s)];

const CHUNK = 1024 * 1024;
const HIGH_WATER = 12 * 1024 * 1024;
const LOW_WATER = 3 * 1024 * 1024;
const SAFE_MSG = 64 * 1024;
const RELAY_ONLY = /[?&]relay=1/.test(location.search);
const S = {
  ws: null, role: null, code: null,
  peers: new Map(), connected: false, iceServers: [],
  sending: new Map(), incoming: new Map(), recvBlobs: [],
  stats: { sentBytes: 0, recvBytes: 0 },
  msgs: [], groups: new Map(), room: { name: '', dp: '', v: 0 },
};

const human = (n) => {
  if (n < 1024) return `${n} B`;
  const u = ['KB', 'MB', 'GB', 'TB']; let i = -1;
  do { n /= 1024; i++; } while (n >= 1024 && i < u.length - 1);
  return `${n.toFixed(n < 10 ? 1 : 0)} ${u[i]}`;
};
const uid = () => Math.random().toString(36).slice(2, 10);
const toast = (msg, kind = 'ok') => {
  const el = document.createElement('div');
  el.className = `toast ${kind === 'ok' ? '' : kind}`;
  el.textContent = msg;
  $('#toasts').appendChild(el);
  setTimeout(() => el.remove(), 2800);
};
const COLORS = ['#6b7c85', '#00a884', '#7f66ff', '#c861f9', '#ff2e74', '#ff8a1f', '#2f7de1', '#e0457b', '#0f9d58', '#b5651d'];
const initial = (n) => ((n || '?').trim()[0] || '?').toUpperCase();

/* ---------------------------------------------------------------- prefs */
const PK = 'rahulshare_prefs_v1';
const mobile = /Android|iPhone|iPad|iPod|Mobile/i.test(navigator.userAgent);
const prefs = Object.assign({
  name: `${mobile ? 'Phone' : 'Computer'} ${10 + Math.floor(Math.random() * 90)}`,
  color: Math.floor(Math.random() * COLORS.length), about: 'Rahul Share pe hoon', dp: '',
  dark: matchMedia('(prefers-color-scheme: dark)').matches, sound: true, enterSend: true, preview: true,
}, (() => { try { return JSON.parse(localStorage.getItem(PK)) || {}; } catch { return {}; } })());
const savePrefs = () => { try { localStorage.setItem(PK, JSON.stringify(prefs)); } catch {} };
const applyTheme = () => { document.body.classList.toggle('dark', !!prefs.dark); document.querySelector('meta[name=theme-color]').content = prefs.dark ? '#202c33' : '#008069'; };
applyTheme();
function setAvatar(el, name, color, dp) {
  el.style.backgroundColor = COLORS[(color || 0) % COLORS.length];
  if (dp) { el.textContent = ''; el.style.backgroundImage = `url(${dp})`; el.style.backgroundSize = 'cover'; el.style.backgroundPosition = 'center'; }
  else { el.textContent = initial(name); el.style.backgroundImage = ''; }
}

/* keyboard-safe viewport height */
function fitVH() { document.documentElement.style.setProperty('--vh', `${(window.visualViewport?.height || innerHeight)}px`); }
fitVH();
window.visualViewport?.addEventListener('resize', () => { fitVH(); scrollDown(false); });
window.addEventListener('resize', fitVH);

/* ---------------------------------------------------------- code inputs */
const digits = $$('#codeinputs input');
const getCode = () => digits.map((d) => d.value).join('');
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
  });
});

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
  ws.onmessage = (ev) => {
    let m; try { m = JSON.parse(ev.data); } catch { return; }
    switch (m.t) {
      case 'created': S.role = 'host'; enterRoom(m.code); break;
      case 'joined': S.role = 'guest'; enterRoom(m.code); break;
      case 'peer':
        Promise.race([S.turnReady, wait(3000)]).then(() => startPeer(m.id, m.initiator));
        break;
      case 'sig': onSignal(m.from, m.data); break;
      case 'peer-left': dropPeer(m.id, true); break;
      case 'error': toast(m.msg || 'error', 'bad'); resetJoin(); setBusy(false); break;
    }
  };
}
connectWS();

/* ------------------------------------------------------------- lobby UI */
function setBusy(b) { $('#createBtn').disabled = b; $('#createBtn').textContent = b ? 'Ruko…' : 'Naya room banao'; }
setAvatar($('#lobbyAvatar'), prefs.name, prefs.color, prefs.dp);
$('#lobbyName').value = prefs.name;
$('#lobbyAvatar').addEventListener('click', () => { prefs.color = (prefs.color + 1) % COLORS.length; savePrefs(); setAvatar($('#lobbyAvatar'), prefs.name, prefs.color, prefs.dp); });
$('#lobbyName').addEventListener('input', (e) => { prefs.name = e.target.value.trim() || 'Guest'; savePrefs(); setAvatar($('#lobbyAvatar'), prefs.name, prefs.color, prefs.dp); });
$('#createBtn').addEventListener('click', () => { setBusy(true); S.ws.send(JSON.stringify({ t: 'create' })); });
$('#joinBtn').addEventListener('click', joinRoom);
function joinRoom() {
  const code = getCode();
  if (code.length !== 3) return toast('3 digit ka code daalo', 'bad');
  $('#joinBtn').disabled = true; $('#joinBtn').textContent = '…';
  S.ws.send(JSON.stringify({ t: 'join', code }));
}
function resetJoin() { digits.forEach((d) => (d.value = '')); $('#joinBtn').disabled = true; $('#joinBtn').textContent = 'Join'; digits[0].focus(); }
{
  const r = new URLSearchParams(location.search).get('room');
  if (r && /^\d{3}$/.test(r)) { [...r].forEach((d, i) => (digits[i].value = d)); $('#joinBtn').disabled = false; }
}

function enterRoom(code) {
  S.code = code; setBusy(false); $('#joinBtn').textContent = 'Join';
  $('#lobby').hidden = true; $('#room').hidden = false;
  S.room = { name: '', dp: '', v: 0 }; applyRoom();
  $('#msgs').innerHTML = ''; S.msgs = []; lastDay = ''; lastSender = null;
  if (history.replaceState) history.replaceState({}, '', `/?room=${code}`);
  sys(S.role === 'host' ? `Tune room ${code} banaya. Doosre devices pe Rahul Share kholo aur ye 3-digit code daalo.` : `Tu room ${code} mein aa gaya.`);
  refreshState();
}

function leaveRoom() {
  try { S.ws.send(JSON.stringify({ t: 'leave' })); } catch {}
  teardownPeers();
  $('#room').hidden = true; $('#lobby').hidden = false;
  history.replaceState({}, '', '/');
  S.code = null; S.role = null; S.msgs = []; resetJoin();
  closeSheets(); hideMenus();
}

/* ------------------------------------------------------------- chat UI */
let lastDay = '', lastSender = null;
const fmtTime = (ts) => new Date(ts).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' });
const dayLabel = (ts) => {
  const d = new Date(ts), t = new Date(); const y = new Date(Date.now() - 864e5);
  if (d.toDateString() === t.toDateString()) return 'Today';
  if (d.toDateString() === y.toDateString()) return 'Yesterday';
  return d.toLocaleDateString();
};
const scrollDown = (smooth = true) => { const m = $('#msgs'); if (m) m.scrollTo({ top: m.scrollHeight, behavior: smooth ? 'smooth' : 'auto' }); };
const nearBottom = () => { const m = $('#msgs'); return m.scrollHeight - m.scrollTop - m.clientHeight < 160; };
const tickSvg = (two) => `<svg viewBox="0 0 24 24">${two ? '<path d="M2 13l4 4L16 7M10 15l2 2L22 7"/>' : '<path d="M5 13l4 4L19 7"/>'}</svg>`;

function sys(text) {
  const el = document.createElement('div'); el.className = 'sysmsg'; el.textContent = text;
  $('#msgs').appendChild(el); scrollDown(false);
}
function addDay(ts) {
  const dl = dayLabel(ts);
  if (dl !== lastDay) { lastDay = dl; const el = document.createElement('div'); el.className = 'sysmsg date'; el.textContent = dl; $('#msgs').appendChild(el); }
}
/* m: {id, out, from, color, ts, text?, file?:{name,size,type,url?}, state} */
function addMessage(m) {
  const stick = nearBottom() || m.out;
  addDay(m.ts);
  const row = document.createElement('div');
  const first = lastSender !== (m.out ? 'me' : m.fromId);
  lastSender = m.out ? 'me' : m.fromId;
  row.className = `msg ${m.out ? 'out' : 'in'}${first ? ' gap' : ''}`;
  row.id = `m-${m.id}`;
  const b = document.createElement('div'); b.className = 'bubble';
  if (!m.out) {   /* sender name above EVERY incoming message (text, photo, video, file, voice) */
    const w = document.createElement('div'); w.className = 'who'; w.textContent = m.from; w.style.color = COLORS[m.color % COLORS.length]; b.appendChild(w);
  }
  const body = document.createElement('div'); body.className = 'body'; b.appendChild(body);
  const meta = document.createElement('div'); meta.className = 'meta';
  meta.innerHTML = `<span>${fmtTime(m.ts)}</span>${m.out ? `<span class="ticks">${tickSvg(false)}</span>` : ''}`;
  b.appendChild(meta);
  row.appendChild(b); $('#msgs').appendChild(row);
  m.el = row; m.body = body; m.metaEl = meta;
  S.msgs.push(m);
  renderBody(m);
  applySearch();
  if (stick) scrollDown(false);
  return m;
}
const EMOJI_ONLY = /^(?:\p{Extended_Pictographic}|\p{Emoji_Modifier}|\u200d|\ufe0f|\s){1,6}$/u;
function renderBody(m) {
  const body = m.body; body.innerHTML = '';
  if (m.text != null) {
    const t = document.createElement('div'); t.className = 'text' + (EMOJI_ONLY.test(m.text) ? ' big' : '');
    t.textContent = m.text; t.dataset.raw = m.text; body.appendChild(t);
    return;
  }
  const f = m.file; if (!f) return;
  const isImg = /^image\//.test(f.type), isVid = /^video\//.test(f.type), isAud = /^audio\//.test(f.type);
  if (f.url && isImg && prefs.preview) {
    const a = document.createElement('div'); a.className = 'media'; const im = new Image(); im.src = f.url; im.alt = f.name; im.onload = () => { if (m.stick) scrollDown(false); };
    a.appendChild(im); im.onclick = () => openViewer(f); a.appendChild(mediaMenuBtn(f)); body.appendChild(a);
  } else if (f.url && isVid && prefs.preview) {
    const a = document.createElement('div'); a.className = 'media'; const v = document.createElement('video'); v.src = f.url; v.controls = true; v.playsInline = true; v.preload = 'metadata'; a.appendChild(v); a.appendChild(mediaMenuBtn(f)); body.appendChild(a);
  } else if (f.url && isAud) {
    const au = document.createElement('audio'); au.src = f.url; au.controls = true; body.appendChild(au);
  }
  const card = document.createElement('div'); card.className = 'filecard' + (m.state === 'failed' ? ' failed' : '');
  const ext = (f.name.split('.').pop() || 'file').slice(0, 4);
  const sub = m.state === 'failed' ? `Fail: ${m.err || 'send nahi hua'}` : m.state === 'done' ? human(f.size) : m.state === 'recv' || m.state === 'send' ? `${human(f.size)} · ${Math.round((m.pct || 0))}%${m.speed ? ' · ' + m.speed : ''}` : human(f.size);
  card.innerHTML = `<div class="fico"></div><div class="finfo"><div class="fname"></div><div class="fsub"></div><div class="prog"><i></i></div></div>`;
  card.querySelector('.fico').textContent = ext;
  card.querySelector('.fname').textContent = f.name;
  card.querySelector('.fsub').textContent = sub;
  card.querySelector('.prog i').style.width = `${m.state === 'done' ? 0 : m.pct || 0}%`;
  if (m.state === 'done' && m.state !== 'failed') card.querySelector('.prog').hidden = true;
  if (f.url && m.state === 'done') {
    const a = document.createElement('a'); a.className = 'dl'; a.href = f.url; a.download = f.name; a.setAttribute('aria-label', 'Save');
    a.innerHTML = '<svg viewBox="0 0 24 24"><path d="M12 4v11M7 11l5 5 5-5M5 20h14"/></svg>'; card.appendChild(a);
  }
  if (!(isAud && f.url) && !((isImg || isVid) && f.url && prefs.preview) || m.state !== 'done') body.appendChild(card);
  else if (isImg || isVid) { const s = document.createElement('div'); s.className = 'tiny muted'; s.textContent = human(f.size); body.appendChild(s); }
  else if (isAud) { const a = document.createElement('a'); a.className = 'linkbtn tiny'; a.href = f.url; a.download = f.name; a.textContent = `Save · ${human(f.size)}`; body.appendChild(a); }
  m.stick = false;
}
function setTicks(m, cls) {
  const t = m.metaEl?.querySelector('.ticks'); if (!t) return;
  t.innerHTML = tickSvg(cls !== 'sent'); t.classList.toggle('read', cls === 'read');
}
function openViewer(f) {
  const body = $('#viewerBody'); body.innerHTML = ''; VIEW.f = f;
  if (/^video\//.test(f.type)) { const v = document.createElement('video'); v.src = f.url; v.controls = true; v.playsInline = true; v.autoplay = true; body.appendChild(v); }
  else { const im = new Image(); im.src = f.url; body.appendChild(im); }
  $('#viewer').hidden = false;
}
const VIEW = { f: null };
$('#viewerSave').onclick = () => VIEW.f && saveToGallery(VIEW.f);
const closeViewer = () => { $('#viewer').hidden = true; $('#viewerBody').innerHTML = ''; };
$('#viewerClose').onclick = closeViewer;
$('#viewer').onclick = (e) => { if (e.target.id === 'viewer') closeViewer(); };

/* search */
function applySearch() {
  const q = ($('#searchInput').value || '').trim().toLowerCase();
  let n = 0;
  for (const m of S.msgs) {
    const hay = (m.text ?? m.file?.name ?? '').toLowerCase();
    const hit = !q || hay.includes(q);
    m.el.style.display = hit ? '' : 'none';
    const t = m.el.querySelector('.text');
    if (t && m.text != null) {
      if (q && hit) { const i = hay.indexOf(q); t.innerHTML = ''; t.append(m.text.slice(0, i)); const mk = document.createElement('mark'); mk.textContent = m.text.slice(i, i + q.length); t.append(mk, m.text.slice(i + q.length)); }
      else t.textContent = m.text;
    }
    if (q && hit) n++;
  }
  $('#searchCount').textContent = q ? `${n} mila` : '';
}
$('#searchBtn').onclick = () => { $('#searchbar').hidden = false; $('#searchInput').focus(); };
$('#searchClose').onclick = () => { $('#searchbar').hidden = true; $('#searchInput').value = ''; applySearch(); };
$('#searchInput').addEventListener('input', applySearch);

/* menu */
const hideMenus = () => { $('#menu').hidden = true; $('#attachSheet').hidden = true; $('#emojiPanel').hidden = true; };
$('#menuBtn').onclick = (e) => { e.stopPropagation(); const v = $('#menu').hidden; hideMenus(); $('#menu').hidden = !v; };
document.addEventListener('click', (e) => { if (!e.target.closest('#menu,#attachSheet,#emojiPanel,#attachBtn,#emojiBtn,#menuBtn')) hideMenus(); });
$('#menu').addEventListener('click', (e) => {
  const act = e.target.dataset.act; if (!act) return; hideMenus();
  if (act === 'info') openSheet('sheetInfo');
  else if (act === 'profile') openSheet('sheetProfile');
  else if (act === 'settings') openSheet('sheetSettings');
  else if (act === 'copy') copyInvite();
  else if (act === 'clear') { $('#msgs').innerHTML = ''; S.msgs = []; lastDay = ''; lastSender = null; sys('Chat saaf kar di (sirf is device pe).'); }
  else if (act === 'leave') leaveRoom();
});
async function copyInvite() { const t = `${location.origin}/?room=${S.code}`; try { await navigator.clipboard.writeText(t); toast('Invite link copy ho gaya'); } catch { toast(`Code: ${S.code}`); } }
$('#infoCopy').onclick = copyInvite;
$('#backBtn').onclick = () => { if (confirm('Room chhodna hai?')) leaveRoom(); };
$('#headText').onclick = () => openSheet('sheetInfo');
$('#roomAvatar').onclick = () => openSheet('sheetInfo');

/* sheets */
function openSheet(id) {
  closeSheets(); $('#scrim').hidden = false; $(`#${id}`).hidden = false;
  if (id === 'sheetInfo') renderInfo();
  if (id === 'sheetProfile') { $('#profName').value = prefs.name; $('#profAbout').value = prefs.about; setAvatar($('#profAvatar'), prefs.name, prefs.color, prefs.dp); $('#profPhotoDel').hidden = !prefs.dp; }
  if (id === 'sheetSettings') { $('#setDark').checked = prefs.dark; $('#setSound').checked = prefs.sound; $('#setEnter').checked = prefs.enterSend; $('#setPrev').checked = prefs.preview; }
}
function closeSheets() { $$('.sheet').forEach((s) => (s.hidden = true)); $('#scrim').hidden = true; }
$('#scrim').onclick = closeSheets;
$$('[data-close]').forEach((b) => (b.onclick = closeSheets));
function renderInfo() {
  $('#infoCode').textContent = `Room ${S.code}`; $('#infoBig').textContent = S.code;
  const list = $('#infoList'); list.innerHTML = '';
  applyRoom(); $('#roomNameInput').value = S.room.name; $('#roomPhotoDel').hidden = !S.room.dp;
  const rows = [{ name: `${prefs.name} (tu)`, color: prefs.color, dp: prefs.dp, sub: prefs.about }];
  for (const P of S.peers.values()) rows.push({ name: P.prof?.name || 'Device', color: P.prof?.color ?? 0, dp: P.prof?.dp, sub: P.ready ? `connected · ${P.route === 'relay' ? 'relay' : 'p2p'}` : P.failed ? 'connect nahi hua' : 'connecting…' });
  $('#infoCount').textContent = `${rows.length} device${rows.length > 1 ? 's' : ''}`;
  for (const r of rows) {
    const d = document.createElement('div'); d.className = 'peerrow';
    d.innerHTML = '<div class="avatar sm"></div><div class="nm"><div class="n"></div><small></small></div>';
    setAvatar(d.querySelector('.avatar'), r.name, r.color, r.dp); d.querySelector('.n').textContent = r.name; d.querySelector('small').textContent = r.sub; list.appendChild(d);
  }
  const routes = [...S.peers.values()].filter((p) => p.ready).map((p) => p.route);
  $('#infoRoute').textContent = !routes.length ? 'koi device connected nahi' : routes.every((r) => r !== 'relay') ? 'seedha device se device (p2p)' : 'relay se connected';
}
$('#profName').addEventListener('input', (e) => { prefs.name = e.target.value.trim() || 'Guest'; savePrefs(); setAvatar($('#profAvatar'), prefs.name, prefs.color, prefs.dp); $('#lobbyName').value = prefs.name; setAvatar($('#lobbyAvatar'), prefs.name, prefs.color, prefs.dp); broadcastProfile(); });
$('#profAbout').addEventListener('input', (e) => { prefs.about = e.target.value; savePrefs(); broadcastProfile(); });
$('#profAvatar').onclick = () => pickDp('me');
$('#profPhoto').onclick = () => pickDp('me');
$('#profColor').onclick = () => { prefs.color = (prefs.color + 1) % COLORS.length; savePrefs(); setAvatar($('#profAvatar'), prefs.name, prefs.color, prefs.dp); setAvatar($('#lobbyAvatar'), prefs.name, prefs.color, prefs.dp); broadcastProfile(); };
$('#profPhotoDel').onclick = () => { prefs.dp = ''; savePrefs(); setAvatar($('#profAvatar'), prefs.name, prefs.color, ''); setAvatar($('#lobbyAvatar'), prefs.name, prefs.color, ''); $('#profPhotoDel').hidden = true; broadcastProfile(); };
$('#setDark').onchange = (e) => { prefs.dark = e.target.checked; savePrefs(); applyTheme(); };
$('#setSound').onchange = (e) => { prefs.sound = e.target.checked; savePrefs(); };
$('#setEnter').onchange = (e) => { prefs.enterSend = e.target.checked; savePrefs(); };
$('#setPrev').onchange = (e) => { prefs.preview = e.target.checked; savePrefs(); };

/* composer */
const input = $('#msgInput');
const syncTyping = () => {
  input.style.height = 'auto'; input.style.height = Math.min(input.scrollHeight, 132) + 'px';
  $('#composer').classList.toggle('typing', input.value.trim().length > 0);
};
input.addEventListener('input', syncTyping);
input.addEventListener('focus', () => { hideMenus(); setTimeout(() => scrollDown(false), 300); });
input.addEventListener('keydown', (e) => {
  if (e.key === 'Enter' && !e.shiftKey && prefs.enterSend && !mobile) { e.preventDefault(); sendText(); }
});
function sendText() {
  const text = input.value.trim(); if (!text) return;
  if (!liveCount()) { toast('Abhi koi device connected nahi hai', 'bad'); return; }
  const id = uid(), ts = Date.now();
  const m = addMessage({ id, out: true, from: prefs.name, color: prefs.color, ts, text, acks: new Set() });
  S.groups.set(id, { m, need: new Set([...S.peers.values()].filter((p) => p.ready).map((p) => p.id)) });
  for (const P of S.peers.values()) if (P.ready) ctrlSend(P, { t: 'chat', id, text, ts });
  setTicks(m, 'sent');
  input.value = ''; syncTyping(); input.focus();
}
const EMOJIS = '😀 😂 🤣 😊 😍 😘 😎 🤔 😢 😭 😡 👍 👎 👏 🙏 🔥 ❤️ 💯 🎉 🥳 😴 🤝 👀 🙌 💪 😅 😉 🥰 😇 🤗 😜 🤩 😬 🙄 😏 🤯 😱 🤡 💀 👋 ✌️ 🤞 👌 🫡 ✅ ❌ ⭐ 🎁 📎 📷 🎵 📄 🚀 ⚡ 🍕 ☕ 🎮 ⚽ 🏏'.split(' ');
$('#emojiPanel').innerHTML = EMOJIS.map((e) => `<button>${e}</button>`).join('');
$('#emojiPanel').addEventListener('click', (e) => { if (e.target.tagName === 'BUTTON') { const p = input.selectionStart ?? input.value.length; input.value = input.value.slice(0, p) + e.target.textContent + input.value.slice(p); syncTyping(); } });
$('#emojiBtn').onclick = (e) => { e.stopPropagation(); const v = $('#emojiPanel').hidden; hideMenus(); $('#emojiPanel').hidden = !v; };
$('#attachBtn').onclick = (e) => { e.stopPropagation(); const v = $('#attachSheet').hidden; hideMenus(); $('#attachSheet').hidden = !v; };
$('#camBtn').onclick = () => openCamera();
const PICK = { doc: '#fDoc', media: '#fMedia', camera: null, audio: '#fAudio', gif: '#fGif', any: '#fDoc' };
$('#attachSheet').addEventListener('click', (e) => { const b = e.target.closest('button'); if (!b) return; hideMenus(); if (b.dataset.pick === 'camera') return openCamera(); $(PICK[b.dataset.pick]).click(); });
['#fDoc', '#fAudio', '#fGif'].forEach((s) => $(s).addEventListener('change', (e) => { handleFiles([...e.target.files]); e.target.value = ''; }));
['#fMedia', '#fCam'].forEach((s) => $(s).addEventListener('change', (e) => { routeMedia([...e.target.files]); e.target.value = ''; }));
window.addEventListener('dragover', (e) => e.preventDefault());
window.addEventListener('drop', (e) => { e.preventDefault(); if (S.code && e.dataTransfer?.files?.length) handleFiles([...e.dataTransfer.files]); });
document.addEventListener('paste', (e) => { if (!S.code) return; const fs = [...(e.clipboardData?.files || [])]; if (fs.length) { e.preventDefault(); handleFiles(fs); } });

/* send button: tap = send text, hold (empty box) = record voice note */
const fab = $('#sendBtn');
let rec = null, holding = false;
fab.addEventListener('click', () => { if (input.value.trim()) sendText(); });
fab.addEventListener('pointerdown', async (e) => {
  if (input.value.trim()) return;
  e.preventDefault();
  if (!liveCount()) return toast('Abhi koi device connected nahi hai', 'bad');
  try { fab.setPointerCapture(e.pointerId); } catch {}
  const startX = e.clientX; const t0 = Date.now();
  holding = true;
  let stream;
  try { stream = await navigator.mediaDevices.getUserMedia({ audio: true }); } catch { return toast('Mic permission nahi mili', 'bad'); }
  const mime = ['audio/webm;codecs=opus', 'audio/webm', 'audio/mp4', 'audio/ogg'].find((t) => window.MediaRecorder && MediaRecorder.isTypeSupported(t)) || '';
  const mr = new MediaRecorder(stream, mime ? { mimeType: mime } : undefined);
  const chunks = []; mr.ondataavailable = (ev) => ev.data.size && chunks.push(ev.data);
  rec = { mr, stream, cancel: false, startX, t0, chunks, mime: mr.mimeType || mime || 'audio/webm' };
  mr.onstop = () => {
    stream.getTracks().forEach((t) => t.stop());
    clearInterval(rec?.timer); $('#recbar').hidden = true; fab.classList.remove('rec');
    const r = rec; rec = null;
    if (r.cancel || Date.now() - r.t0 < 600) return;
    const ext = /mp4/.test(r.mime) ? 'm4a' : /ogg/.test(r.mime) ? 'ogg' : 'webm';
    handleFiles([new File(r.chunks, `voice-${new Date().toISOString().slice(11, 19).replace(/:/g, '')}.${ext}`, { type: r.mime.split(';')[0] })]);
  };
  if (!holding) { stream.getTracks().forEach((t) => t.stop()); rec = null; return; }
  mr.start(); fab.classList.add('rec'); $('#recbar').hidden = false;
  rec.timer = setInterval(() => { const s = Math.floor((Date.now() - rec.t0) / 1000); $('#recTime').textContent = `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`; }, 250);
  if (rec.released) mr.stop();
});
const endRec = (cancelIf) => (e) => {
  holding = false;
  if (!rec) return;
  if (cancelIf && e.clientX - rec.startX > -80) { /* normal release */ }
  else if (cancelIf) rec.cancel = true;
  if (rec.mr.state === 'recording') rec.mr.stop(); else rec.released = true;
};
fab.addEventListener('pointerup', endRec(true));
fab.addEventListener('pointercancel', () => { holding = false; if (rec) { rec.cancel = true; if (rec.mr.state === 'recording') rec.mr.stop(); else rec.released = true; } });
$('#recCancel').onclick = () => { if (rec) { rec.cancel = true; rec.mr.stop(); } };
fab.addEventListener('contextmenu', (e) => e.preventDefault());

/* ------------------------------------------------------------ status */
const beep = () => {
  if (!prefs.sound) return;
  try { const c = (beep.c ||= new (window.AudioContext || window.webkitAudioContext)()); const o = c.createOscillator(), g = c.createGain(); o.frequency.value = 880; g.gain.value = 0.05; o.connect(g); g.connect(c.destination); o.start(); o.stop(c.currentTime + 0.1); } catch {}
};
const liveCount = () => [...S.peers.values()].filter((p) => p.ready).length;
function setBanner(text, err) { const b = $('#banner'); b.hidden = !text; b.textContent = text || ''; b.classList.toggle('err', !!err); }
function refreshState() {
  const n = liveCount(); S.connected = n > 0;
  const sub = $('#roomSub');
  const names = [...S.peers.values()].filter((p) => p.ready).map((p) => p.prof?.name || 'Device');
  if (n > 0) {
    const relay = [...S.peers.values()].some((p) => p.ready && p.route === 'relay');
    sub.textContent = `${[prefs.name + ' (tu)', ...names].join(', ')} · ${relay ? 'relay' : 'p2p'}`;
    setBanner(relay ? 'Relay se connected. Badi files pe relay ki limit lag sakti hai.' : '', false);
  } else if (S.peers.size && [...S.peers.values()].every((p) => p.failed)) {
    sub.textContent = 'connect nahi hua';
  } else sub.textContent = S.peers.size ? 'connecting… (network check ho raha hai)' : 'koi device nahi. Code share karo';
  if (!n && !S.peers.size) setBanner('', false);
}

/* --------------------------------------------------------------- WebRTC */
async function routeOf(pc) {
  try {
    const stats = await pc.getStats(); let pair; const cands = {};
    stats.forEach((r) => { if (r.type === 'local-candidate') cands[r.id] = r; if (r.type === 'candidate-pair' && r.nominated && r.state === 'succeeded') pair = r; });
    const l = pair && cands[pair.localCandidateId];
    return l ? (l.candidateType === 'relay' ? 'relay' : 'direct') : 'direct';
  } catch { return 'direct'; }
}
const sendSig = (to, data) => S.ws.send(JSON.stringify({ t: 'sig', to, data }));
const ctrlSend = (P, o) => { try { P.ctrl.send(JSON.stringify(o)); } catch {} };
const profMsg = () => ({ t: 'prof', name: prefs.name, color: prefs.color, about: prefs.about, dp: prefs.dp || '' });
const broadcastProfile = () => { for (const P of S.peers.values()) if (P.ready) ctrlSend(P, profMsg()); };
const broadcastRoom = () => { for (const P of S.peers.values()) if (P.ready) ctrlSend(P, { t: 'room', ...S.room, by: prefs.name }); };

function startPeer(id, initiator) {
  if (S.peers.has(id)) return S.peers.get(id);
  const pc = new RTCPeerConnection({ iceServers: S.iceServers, bundlePolicy: 'max-bundle', iceTransportPolicy: RELAY_ONLY ? 'relay' : 'all' });
  const P = { id, pc, ctrl: null, ready: false, short: id.slice(0, 4), prof: null };
  S.peers.set(id, P);
  refreshState();
  pc.onconnectionstatechange = async () => {
    const st = pc.connectionState;
    if (st === 'connected') { clearTimeout(P.timer); P.route = await routeOf(pc); refreshState(); }
    else if (st === 'failed') peerFailed(P);
    else if (st === 'closed') dropPeer(id);
  };
  pc.oniceconnectionstatechange = () => { if (pc.iceConnectionState === 'failed') peerFailed(P); };
  pc.ondatachannel = (e) => { if (e.channel.label === 'ctrl') attachCtrl(P, e.channel); else attachFileChannel(P, e.channel); };
  if (initiator) {
    attachCtrl(P, pc.createDataChannel('ctrl', { ordered: true }));
    pc.createOffer().then((o) => pc.setLocalDescription(o)).then(() => gathered(pc)).then(() => sendSig(id, { sdp: pc.localDescription }));
  }
  P.timer = setTimeout(() => { if (!P.ready) peerFailed(P); }, 25000);
  return P;
}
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
  P.failed = true; refreshState();
  setBanner('Connect nahi ho paya. Dono devices pe page reload karke dobara try karo.', true);
}
async function onSignal(from, data) {
  const P = S.peers.get(from) || startPeer(from, false);
  const pc = P.pc;
  try {
    if (data.sdp) {
      await pc.setRemoteDescription(data.sdp);
      if (data.sdp.type === 'offer') { const a = await pc.createAnswer(); await pc.setLocalDescription(a); await gathered(pc); sendSig(from, { sdp: pc.localDescription }); }
    } else if (data.candidate) await pc.addIceCandidate(data.candidate).catch(() => {});
  } catch (e) { console.warn('signal', e); }
}
function dropPeer(id, announce) {
  const P = S.peers.get(id); if (!P) return;
  S.peers.delete(id); try { P.pc.close(); } catch {}
  if (P.joinedShown) sys(`${P.prof?.name || 'Ek device'} chala gaya`);
  refreshState();
}
function teardownPeers() {
  for (const P of S.peers.values()) { try { P.pc.close(); } catch {} }
  S.peers.clear(); S.connected = false; S.sending.clear(); S.incoming.clear(); S.groups.clear();
}

function attachCtrl(P, ch) {
  P.ctrl = ch; ch.binaryType = 'arraybuffer';
  const open = () => {
    P.ready = true; P.failed = false; clearTimeout(P.timer);
    routeOf(P.pc).then((r) => { P.route = r; refreshState(); });
    ctrlSend(P, profMsg());
    if (S.room.v) ctrlSend(P, { t: 'room', ...S.room, by: prefs.name });
    refreshState();
  };
  ch.onopen = open; if (ch.readyState === 'open') open();
  ch.onclose = () => { P.ready = false; refreshState(); };
  ch.onmessage = (ev) => {
    let m; try { m = JSON.parse(ev.data); } catch { return; }
    if (m.t === 'prof') {
      const first = !P.prof; P.prof = { name: m.name, color: m.color, about: m.about, dp: m.dp || '' };
      if (first && !P.joinedShown) { P.joinedShown = true; sys(`${m.name} aa gaya`); beep(); }
      refreshState();
      if (!$('#sheetInfo').hidden) renderInfo();
    } else if (m.t === 'room') {
      if ((m.v || 0) > S.room.v) {
        const nameChanged = m.name !== S.room.name, dpChanged = m.dp !== S.room.dp;
        S.room = { name: m.name || '', dp: m.dp || '', v: m.v };
        applyRoom();
        if (nameChanged && m.name) sys(`${m.by || 'Kisi ne'} ne room ka naam "${m.name}" kar diya`);
        else if (dpChanged) sys(`${m.by || 'Kisi ne'} ne room ki photo badli`);
      }
    } else if (m.t === 'chat') {
      addMessage({ id: `${P.id}-${m.id}`, out: false, fromId: P.id, from: P.prof?.name || 'Device', color: P.prof?.color ?? 0, ts: m.ts || Date.now(), text: m.text });
      ctrlSend(P, { t: 'ack', id: m.id }); beep();
    } else if (m.t === 'ack') {
      const g = S.groups.get(m.id); if (!g) return;
      g.need.delete(P.id); setTicks(g.m, g.need.size ? 'sent' : 'read');
      if (g.m.acks) g.m.acks.add(P.id);
      if (g.m.file && !g.need.size) setTicks(g.m, 'read'); else if (g.m.file) setTicks(g.m, 'sent');
    } else if (m.t === 'meta') {
      const rec = S.incoming.get(m.id) || { chunks: [], received: 0 };
      Object.assign(rec, { name: m.name, size: m.size, type: m.type, P });
      if (!rec.msg) rec.msg = addMessage({ id: `${P.id}-${m.id}`, out: false, fromId: P.id, from: P.prof?.name || 'Device', color: P.prof?.color ?? 0, ts: m.ts || Date.now(), file: { name: m.name, size: m.size, type: m.type }, state: 'recv', pct: 0, stick: true });
      S.incoming.set(m.id, rec); maybeFinalize(m.id);
    } else if (m.t === 'end') { const rec = S.incoming.get(m.id); if (rec) rec.endSeen = true; }
  };
}

/* ---------------------------------------------------------- send pipeline */
function handleFiles(files) {
  if (!files.length) return;
  if (!liveCount()) { toast('Abhi koi device connected nahi hai', 'bad'); return; }
  for (const f of files) queueSend(f);
}
function queueSend(file) {
  const gid = uid();
  const url = /^(image|video|audio)\//.test(file.type) ? URL.createObjectURL(file) : null;
  const m = addMessage({ id: gid, out: true, from: prefs.name, color: prefs.color, ts: Date.now(), file: { name: file.name, size: file.size, type: file.type, url }, state: 'send', pct: 0, stick: true });
  const peers = [...S.peers.values()].filter((p) => p.ready);
  const grp = { m, file, sts: [], need: new Set(peers.map((p) => p.id)), t0: performance.now(), lastT: performance.now(), lastB: 0 };
  S.groups.set(gid, grp);
  for (const P of peers) { const st = { id: gid, P, file, sent: 0, grp, done: false }; grp.sts.push(st); S.sending.set(`${gid}:${P.id}`, st); pump(st); }
}
function groupProgress(grp) {
  const tot = grp.sts.reduce((a, s) => a + s.sent, 0) / Math.max(1, grp.sts.length);
  const m = grp.m; m.pct = Math.min(100, (tot / Math.max(1, grp.file.size)) * 100);
  const now = performance.now();
  if (now - grp.lastT > 400) { const bps = ((tot - grp.lastB) / (now - grp.lastT)) * 1000; m.speed = `${human(bps)}/s`; grp.lastT = now; grp.lastB = tot; }
  else if (m.pct < 100) { /* throttle re-render */ }
  if (now - (grp.lastR || 0) > 200) { grp.lastR = now; renderBody(m); }
  if (grp.sts.every((s) => s.done)) { m.state = 'done'; m.speed = ''; setTicks(m, 'sent'); renderBody(m); S.stats.sentBytes += grp.file.size; }
}
async function pump(st) {
  const { file, grp } = st; const P = st.P;
  let ch;
  try { ch = P.pc.createDataChannel(`f-${st.id}`, { ordered: true }); } catch { return failSend(st, 'channel error'); }
  ch.binaryType = 'arraybuffer'; ch.bufferedAmountLowThreshold = LOW_WATER;
  ch.onopen = async () => {
    const maxMsg = Math.max(SAFE_MSG, P.pc?.sctp?.maxMessageSize || 0);
    ctrlSend(P, { t: 'meta', id: st.id, name: file.name, size: file.size, type: file.type || 'application/octet-stream', ts: Date.now() });
    let offset = 0;
    try {
      while (offset < file.size) {
        if (ch.readyState !== 'open') throw new Error('channel closed');
        await drain(ch);
        const buf = await file.slice(offset, Math.min(offset + CHUNK, file.size)).arrayBuffer();
        for (let p = 0; p < buf.byteLength; p += maxMsg) {
          const len = Math.min(maxMsg, buf.byteLength - p);
          await sendWithBackpressure(ch, p === 0 && len === buf.byteLength ? buf : new Uint8Array(buf, p, len));
        }
        offset += buf.byteLength; st.sent = offset; groupProgress(grp);
      }
      ctrlSend(P, { t: 'end', id: st.id });
      st.done = true; groupProgress(grp);
    } catch (e) { failSend(st, e.message || 'send failed'); }
    finally {
      const w = setInterval(() => { if (ch.bufferedAmount === 0 || ch.readyState !== 'open') { clearInterval(w); try { ch.close(); } catch {} } }, 60);
      setTimeout(() => { clearInterval(w); try { ch.close(); } catch {} }, 20000);
    }
  };
}
function failSend(st, msg) { const m = st.grp.m; m.state = 'failed'; m.err = msg; renderBody(m); toast(`Fail: ${st.file.name}`, 'bad'); }
function drain(ch) {
  if (ch.bufferedAmount <= HIGH_WATER) return Promise.resolve();
  return new Promise((res) => { const done = () => { ch.removeEventListener('bufferedamountlow', done); clearTimeout(t); res(); }; const t = setTimeout(done, 250); ch.addEventListener('bufferedamountlow', done); });
}
async function sendWithBackpressure(ch, piece) {
  for (let tries = 0; tries < 4000; tries++) {
    if (ch.readyState !== 'open') throw new Error('channel closed');
    if (ch.bufferedAmount > HIGH_WATER) { await drain(ch); continue; }
    try { ch.send(piece); return; } catch (e) { if (!/queue is full|still in use|not open/i.test(e.message)) throw e; await drain(ch); }
  }
  throw new Error('send queue stuck');
}

/* ------------------------------------------------------- receive pipeline */
function attachFileChannel(P, ch) {
  const id = (ch.label || '').replace(/^f-/, '');
  let rec = S.incoming.get(id);
  if (!rec) { rec = { name: 'file', size: 0, type: '', chunks: [], received: 0, channelClosed: false, P }; S.incoming.set(id, rec); }
  rec.ch = ch; ch.binaryType = 'arraybuffer';
  rec.lastT = performance.now(); rec.lastB = 0;
  ch.onmessage = (ev) => {
    if (typeof ev.data === 'string') return;
    rec.chunks.push(ev.data); rec.received += ev.data.byteLength;
    const now = performance.now();
    if (now - rec.lastT > 300 && rec.msg && rec.size) {
      const bps = ((rec.received - rec.lastB) / (now - rec.lastT)) * 1000;
      rec.msg.pct = Math.min(100, (rec.received / rec.size) * 100); rec.msg.speed = `${human(bps)}/s`;
      renderBody(rec.msg); rec.lastT = now; rec.lastB = rec.received;
    }
  };
  ch.onclose = () => { rec.channelClosed = true; maybeFinalize(id); };
}
function maybeFinalize(id) {
  const rec = S.incoming.get(id);
  if (!rec || rec.finalized || !rec.channelClosed || !rec.size || !rec.msg) return;
  rec.finalized = true;
  const blob = new Blob(rec.chunks, { type: rec.type || 'application/octet-stream' });
  rec.chunks = [];
  const m = rec.msg; m.file.url = URL.createObjectURL(blob); m.file.size = blob.size; m.state = 'done'; m.speed = ''; m.stick = nearBottom();
  S.stats.recvBytes += blob.size;
  renderBody(m); if (m.stick) setTimeout(() => scrollDown(false), 60);
  ctrlSend(rec.P, { t: 'ack', id }); beep();
}


/* ============================================================ room name + photo */
function applyRoom() {
  const t = S.room.name || `Room ${S.code || ''}`.trim();
  $('#roomTitle').textContent = t;
  const ra = $('#roomAvatar');
  if (S.room.dp) setAvatar(ra, t, 1, S.room.dp); else { setAvatar(ra, '#', 1, ''); ra.textContent = '#'; ra.style.backgroundColor = '#00a884'; }
  const ia = $('#infoAvatar');
  if (S.room.dp) setAvatar(ia, t, 1, S.room.dp); else { setAvatar(ia, '#', 1, ''); ia.textContent = '#'; ia.style.backgroundColor = '#00a884'; }
  $('#infoCode').textContent = t;
}
$('#roomNameInput').addEventListener('input', (e) => {
  S.room = { ...S.room, name: e.target.value.trim().slice(0, 30), v: Date.now() };
  applyRoom(); broadcastRoom();
});
$('#infoAvatar').onclick = () => pickDp('room');
$('#roomPhoto').onclick = () => pickDp('room');
$('#roomPhotoDel').onclick = () => { S.room = { ...S.room, dp: '', v: Date.now() }; applyRoom(); $('#roomPhotoDel').hidden = true; broadcastRoom(); };

/* square-crop + shrink a picture to a small data URL (for DP) */
async function toBitmap(file) {
  try { return await createImageBitmap(file, { imageOrientation: 'from-image' }); }
  catch { return await new Promise((res, rej) => { const im = new Image(); im.onload = () => res(im); im.onerror = rej; im.src = URL.createObjectURL(file); }); }
}
async function fileToDp(file, size = 160) {
  const bm = await toBitmap(file); const w = bm.width, h = bm.height, m = Math.min(w, h);
  const c = document.createElement('canvas'); c.width = c.height = size;
  c.getContext('2d').drawImage(bm, (w - m) / 2, (h - m) / 2, m, m, 0, 0, size, size);
  return c.toDataURL('image/jpeg', 0.82);
}
let dpTarget = 'me';
function pickDp(target) { dpTarget = target; $('#fDp').click(); }
$('#fDp').addEventListener('change', async (e) => {
  const f = e.target.files[0]; e.target.value = ''; if (!f) return;
  try {
    const dp = await fileToDp(f);
    if (dpTarget === 'me') {
      prefs.dp = dp; savePrefs();
      setAvatar($('#profAvatar'), prefs.name, prefs.color, dp); setAvatar($('#lobbyAvatar'), prefs.name, prefs.color, dp);
      $('#profPhotoDel').hidden = false; broadcastProfile(); toast('Profile photo badal gayi');
    } else {
      S.room = { ...S.room, dp, v: Date.now() }; applyRoom(); $('#roomPhotoDel').hidden = false; broadcastRoom(); toast('Room photo badal gayi (sabko dikhegi)');
    }
    if (!$('#sheetInfo').hidden) renderInfo();
  } catch { toast('Photo load nahi hui', 'bad'); }
});

/* ============================================================ media 3-dot: save / view in gallery */
const MM = { f: null };
function mediaMenuBtn(f) {
  const b = document.createElement('button'); b.className = 'mmenu'; b.setAttribute('aria-label', 'Media options');
  b.innerHTML = '<svg viewBox="0 0 24 24" class="fill"><circle cx="12" cy="5" r="1.8"/><circle cx="12" cy="12" r="1.8"/><circle cx="12" cy="19" r="1.8"/></svg>';
  b.onclick = (e) => {
    e.stopPropagation(); MM.f = f;
    const menu = $('#mediaMenu'); menu.hidden = false;
    const r = b.getBoundingClientRect();
    menu.style.top = `${Math.min(r.bottom + 4, innerHeight - 120)}px`;
    menu.style.left = `${Math.max(8, Math.min(r.right - 190, innerWidth - 198))}px`; menu.style.right = 'auto';
  };
  return b;
}
$('#mediaMenu').addEventListener('click', (e) => {
  const act = e.target.dataset.m; $('#mediaMenu').hidden = true;
  if (!act || !MM.f) return;
  if (act === 'view') openViewer(MM.f); else saveToGallery(MM.f);
});
document.addEventListener('click', (e) => { if (!e.target.closest('#mediaMenu,.mmenu')) $('#mediaMenu').hidden = true; });
async function saveToGallery(f) {
  try {
    const blob = await (await fetch(f.url)).blob();
    const file = new File([blob], f.name, { type: f.type || blob.type });
    const ios = /iPhone|iPad|iPod/i.test(navigator.userAgent);
    if (ios && navigator.canShare && navigator.canShare({ files: [file] })) {
      try { await navigator.share({ files: [file] }); toast('Share sheet se "Save Image/Video" dabao'); return; } catch (err) { if (err.name === 'AbortError') return; }
    }
    const a = document.createElement('a'); a.href = f.url; a.download = f.name; document.body.appendChild(a); a.click(); a.remove();
    toast('Save ho gaya. Gallery / Downloads mein dekho');
  } catch { toast('Save nahi hua', 'bad'); }
}

/* ============================================================ live camera */
const CAM = { stream: null, facing: 'environment' };
async function startCam() {
  stopCam();
  CAM.stream = await navigator.mediaDevices.getUserMedia({ video: { facingMode: CAM.facing, width: { ideal: 1920 }, height: { ideal: 1080 } }, audio: false });
  const v = $('#camVideo'); v.srcObject = CAM.stream; await v.play().catch(() => {});
}
function stopCam() { if (CAM.stream) CAM.stream.getTracks().forEach((t) => t.stop()); CAM.stream = null; $('#camVideo').srcObject = null; }
async function openCamera() {
  if (!navigator.mediaDevices?.getUserMedia) { $('#fCam').click(); return; }
  try { $('#camera').hidden = false; await startCam(); }
  catch { $('#camera').hidden = true; stopCam(); toast('Camera permission nahi mili, phone ka camera khol raha hoon', 'bad'); $('#fCam').click(); }
}
$('#camClose').onclick = () => { $('#camera').hidden = true; stopCam(); };
$('#camFlip').onclick = async () => { CAM.facing = CAM.facing === 'environment' ? 'user' : 'environment'; try { await startCam(); } catch { toast('Camera nahi badla', 'bad'); } };
$('#camShot').onclick = () => {
  const v = $('#camVideo'); if (!v.videoWidth) return toast('Camera abhi ready nahi', 'bad');
  const c = document.createElement('canvas'); c.width = v.videoWidth; c.height = v.videoHeight;
  const x = c.getContext('2d'); if (CAM.facing === 'user') { x.translate(c.width, 0); x.scale(-1, 1); }
  x.drawImage(v, 0, 0);
  c.toBlob((b) => {
    $('#camera').hidden = true; stopCam();
    openEditor([new File([b], `camera-${stamp()}.jpg`, { type: 'image/jpeg' })]);
  }, 'image/jpeg', 0.92);
};
const stamp = () => new Date().toISOString().slice(11, 19).replace(/:/g, '');

/* ============================================================ photo editor */
const FILTERS = {
  Original: { br: 0, c: 1, s: 1, m: [1, 1, 1] },
  Vivid: { br: 0, c: 1.15, s: 1.55, m: [1, 1, 1] },
  Warm: { br: 4, c: 1.04, s: 1.1, m: [1.09, 1.01, 0.88] },
  Cool: { br: 0, c: 1.04, s: 1.05, m: [0.9, 1, 1.12] },
  Fade: { br: 22, c: 0.82, s: 0.78, m: [1, 1, 1.03] },
  Vintage: { br: 8, c: 0.95, s: 0.7, m: [1.1, 0.98, 0.8] },
  Sepia: { br: 10, c: 1, s: 0, m: [1.18, 0.95, 0.68] },
  'B&W': { br: 0, c: 1.1, s: 0, m: [1, 1, 1] },
  Noir: { br: -12, c: 1.45, s: 0, m: [1, 1, 1] },
};
const SWATCH = ['#ffffff', '#111111', '#ff3b30', '#ff9500', '#ffd60a', '#34c759', '#0a84ff', '#bf5af2'];
const ED = { src: null, file: null, queue: [], total: 0, idx: 0, rot: 0, flip: false, filter: 'Original', br: 0, co: 0, sa: 0,
  ratio: 0, zoom: 1, cx: 0.5, cy: 0.5, strokes: [], texts: [], tab: 'Filter', color: '#ff3b30', out: null, raf: 0, thumbs: [] };
const ecv = $('#edCanvas'), ectx = ecv.getContext('2d', { willReadFrequently: true });

function routeMedia(files) {
  const imgs = [], rest = [];
  for (const f of files) (/^image\/(jpeg|png|webp|heic|heif|bmp)/i.test(f.type) && !/gif/.test(f.type) ? imgs : rest).push(f);
  if (rest.length) handleFiles(rest);
  if (imgs.length) openEditor(imgs);
}
function openEditor(files) {
  ED.queue = files.slice(); ED.total = files.length; ED.idx = 0; nextEdit();
}
async function nextEdit() {
  const f = ED.queue.shift();
  if (!f) { $('#editor').hidden = true; ED.src = null; return; }
  ED.idx++; ED.file = f;
  try { ED.src = await toBitmap(f); } catch { toast('Photo khul nahi payi, seedha bhej raha hoon', 'bad'); handleFiles([f]); return nextEdit(); }
  Object.assign(ED, { rot: 0, flip: false, filter: 'Original', br: 0, co: 0, sa: 0, ratio: 0, zoom: 1, cx: 0.5, cy: 0.5, strokes: [], texts: [] });
  $('#slBr').value = 0; $('#slCo').value = 0; $('#slSa').value = 0; $('#slZoom').value = 100; $('#edCaption').value = '';
  $$('#cropChips [data-r]').forEach((b) => b.classList.toggle('on', b.dataset.r === '0'));
  $('#edCount').textContent = ED.total > 1 ? `Photo ${ED.idx} / ${ED.total}` : '';
  $('#editor').hidden = false; setTab('Filter'); buildThumbs(); drawEd();
}
/* base = source rotated/flipped, scaled so its long side <= max */
function baseCanvas(max) {
  const sw = ED.src.width, sh = ED.src.height, swap = ED.rot % 2 === 1;
  const bw = swap ? sh : sw, bh = swap ? sw : sh, k = Math.min(1, max / Math.max(bw, bh));
  const c = document.createElement('canvas'); c.width = Math.round(bw * k); c.height = Math.round(bh * k);
  const x = c.getContext('2d'); x.translate(c.width / 2, c.height / 2); x.rotate((ED.rot * Math.PI) / 2); if (ED.flip) x.scale(-1, 1);
  const dw = sw * k, dh = sh * k; x.drawImage(ED.src, -dw / 2, -dh / 2, dw, dh);
  return c;
}
function cropRect(bw, bh) {
  let w = bw, h = bh;
  if (ED.ratio) { if (bw / bh > ED.ratio) w = bh * ED.ratio; else h = bw / ED.ratio; }
  w /= ED.zoom; h /= ED.zoom;
  const x = Math.max(0, Math.min(bw - w, ED.cx * bw - w / 2)), y = Math.max(0, Math.min(bh - h, ED.cy * bh - h / 2));
  return { x, y, w, h };
}
function pixelOps(img, f, br, co, sa) {
  const d = img.data, P = FILTERS[f] || FILTERS.Original;
  const add = br * 2.55 + P.br, c = (1 + co / 100) * P.c, s = Math.max(0, (1 + sa / 100) * P.s), m = P.m;
  for (let i = 0; i < d.length; i += 4) {
    let r = d[i] + add, g = d[i + 1] + add, b = d[i + 2] + add;
    r = (r - 128) * c + 128; g = (g - 128) * c + 128; b = (b - 128) * c + 128;
    const l = 0.299 * r + 0.587 * g + 0.114 * b;
    r = (l + (r - l) * s) * m[0]; g = (l + (g - l) * s) * m[1]; b = (l + (b - l) * s) * m[2];
    d[i] = r; d[i + 1] = g; d[i + 2] = b;
  }
  return img;
}
/* render the full edit into canvas `cv` at long-side <= max */
function renderEdit(cv, max) {
  const base = baseCanvas(max), r = cropRect(base.width, base.height);
  cv.width = Math.max(1, Math.round(r.w)); cv.height = Math.max(1, Math.round(r.h));
  const x = cv.getContext('2d', { willReadFrequently: true });
  x.drawImage(base, r.x, r.y, r.w, r.h, 0, 0, cv.width, cv.height);
  const img = x.getImageData(0, 0, cv.width, cv.height);
  x.putImageData(pixelOps(img, ED.filter, ED.br, ED.co, ED.sa), 0, 0);
  const W = cv.width, H = cv.height;
  x.lineCap = 'round'; x.lineJoin = 'round';
  for (const st of ED.strokes) {
    x.strokeStyle = st.color; x.lineWidth = st.w * W; x.beginPath();
    st.pts.forEach(([px, py], i) => (i ? x.lineTo(px * W, py * H) : x.moveTo(px * W, py * H)));
    if (st.pts.length === 1) x.lineTo(st.pts[0][0] * W + 0.1, st.pts[0][1] * H);
    x.stroke();
  }
  for (const t of ED.texts) {
    const fs = t.size * W; x.font = `700 ${fs}px system-ui,-apple-system,"Noto Sans Devanagari",sans-serif`; x.textAlign = 'center'; x.textBaseline = 'middle';
    x.lineWidth = fs * 0.16; x.strokeStyle = t.color === '#ffffff' ? 'rgba(0,0,0,.65)' : 'rgba(255,255,255,.85)'; x.strokeText(t.t, t.x * W, t.y * H);
    x.fillStyle = t.color; x.fillText(t.t, t.x * W, t.y * H);
  }
}
function drawEd() { cancelAnimationFrame(ED.raf); ED.raf = requestAnimationFrame(() => { if (ED.src) renderEdit(ecv, 1100); }); }
function buildThumbs() {
  const strip = $('#filterStrip'); strip.innerHTML = '';
  const save = { f: ED.filter, br: ED.br, co: ED.co, sa: ED.sa };
  const sw = ED.src.width, sh = ED.src.height, m = Math.min(sw, sh);
  for (const name of Object.keys(FILTERS)) {
    const c = document.createElement('canvas'); c.width = c.height = 64;
    const x = c.getContext('2d', { willReadFrequently: true }); x.drawImage(ED.src, (sw - m) / 2, (sh - m) / 2, m, m, 0, 0, 64, 64);
    x.putImageData(pixelOps(x.getImageData(0, 0, 64, 64), name, 0, 0, 0), 0, 0);
    const b = document.createElement('button'); b.className = 'fthumb' + (name === ED.filter ? ' on' : ''); b.dataset.f = name; b.append(c, Object.assign(document.createElement('span'), { textContent: name }));
    strip.appendChild(b);
  }
}
$('#filterStrip').addEventListener('click', (e) => {
  const b = e.target.closest('.fthumb'); if (!b) return; ED.filter = b.dataset.f;
  $$('#filterStrip .fthumb').forEach((x) => x.classList.toggle('on', x === b)); drawEd();
});
for (const [id, k] of [['#slBr', 'br'], ['#slCo', 'co'], ['#slSa', 'sa']]) $(id).addEventListener('input', (e) => { ED[k] = +e.target.value; drawEd(); });
$('#slZoom').addEventListener('input', (e) => { ED.zoom = +e.target.value / 100; drawEd(); });
$('#cropChips').addEventListener('click', (e) => { const b = e.target.closest('[data-r]'); if (!b) return; ED.ratio = +b.dataset.r; $$('#cropChips [data-r]').forEach((x) => x.classList.toggle('on', x === b)); drawEd(); });
const rot = (d) => { ED.rot = (ED.rot + d + 4) % 4; ED.cx = ED.cy = 0.5; ED.strokes = []; ED.texts = []; drawEd(); };
$('#edRotL').onclick = () => rot(-1); $('#edRotR').onclick = () => rot(1);
$('#edFlip').onclick = () => { ED.flip = !ED.flip; ED.strokes = []; ED.texts = []; drawEd(); };
function setTab(t) {
  ED.tab = t;
  $$('#edTabs button').forEach((b) => b.classList.toggle('on', b.dataset.tab === t));
  for (const n of ['Filter', 'Adjust', 'Crop', 'Draw', 'Text']) $(`#p${n}`).hidden = n !== t;
  ecv.style.cursor = t === 'Draw' ? 'crosshair' : 'default';
}
$('#edTabs').addEventListener('click', (e) => { const b = e.target.closest('[data-tab]'); if (b) setTab(b.dataset.tab); });
$$('.swatches').forEach((sw) => {
  sw.innerHTML = SWATCH.map((c) => `<button style="background:${c}" data-c="${c}"></button>`).join('');
  sw.addEventListener('click', (e) => { const b = e.target.closest('[data-c]'); if (!b) return; ED.color = b.dataset.c; $$('.swatches button').forEach((x) => x.classList.toggle('on', x.dataset.c === ED.color)); });
});
$$('.swatches button').forEach((x) => x.classList.toggle('on', x.dataset.c === ED.color));
$('#edTextAdd').onclick = () => {
  const t = $('#edTextIn').value.trim(); if (!t) return;
  ED.texts.push({ t, x: 0.5, y: 0.5, color: ED.color, size: 0.075 }); $('#edTextIn').value = ''; drawEd();
};
$('#edUndo').onclick = () => { if (ED.tab === 'Text' && ED.texts.length) ED.texts.pop(); else if (ED.strokes.length) ED.strokes.pop(); else ED.texts.pop(); drawEd(); };
/* pointer: draw / move text / pan crop */
let drag = null;
const norm = (e) => { const r = ecv.getBoundingClientRect(); return [(e.clientX - r.left) / r.width, (e.clientY - r.top) / r.height]; };
ecv.addEventListener('pointerdown', (e) => {
  if (!ED.src) return; ecv.setPointerCapture(e.pointerId); const [x, y] = norm(e);
  if (ED.tab === 'Draw') { const st = { color: ED.color, w: 0.012, pts: [[x, y]] }; ED.strokes.push(st); drag = { k: 'draw', st }; drawEd(); }
  else if (ED.tab === 'Text') {
    let best = null, bd = 0.12; for (const t of ED.texts) { const d = Math.hypot(t.x - x, (t.y - y) * (ecv.height / ecv.width)); if (d < bd) { bd = d; best = t; } }
    if (best) drag = { k: 'text', t: best, dx: best.x - x, dy: best.y - y };
  } else if (ED.tab === 'Crop') drag = { k: 'pan', x, y, cx: ED.cx, cy: ED.cy };
});
ecv.addEventListener('pointermove', (e) => {
  if (!drag) return; const [x, y] = norm(e);
  if (drag.k === 'draw') { drag.st.pts.push([x, y]); drawEd(); }
  else if (drag.k === 'text') { drag.t.x = x + drag.dx; drag.t.y = y + drag.dy; drawEd(); }
  else if (drag.k === 'pan') { ED.cx = drag.cx - (x - drag.x) / ED.zoom; ED.cy = drag.cy - (y - drag.y) / ED.zoom; drawEd(); }
});
const endDrag = () => { drag = null; };
ecv.addEventListener('pointerup', endDrag); ecv.addEventListener('pointercancel', endDrag);
$('#edClose').onclick = () => { ED.queue = []; $('#editor').hidden = true; ED.src = null; };
$('#edOrig').onclick = () => { const f = ED.file; const cap = $('#edCaption').value.trim(); sendEdited(f, cap); };
$('#edSend').onclick = () => {
  const cv = document.createElement('canvas'); renderEdit(cv, 1600);
  const cap = $('#edCaption').value.trim(); const base = (ED.file.name || 'photo').replace(/\.[^.]+$/, '');
  cv.toBlob((b) => sendEdited(new File([b], `${base}-edit.jpg`, { type: 'image/jpeg' }), cap), 'image/jpeg', 0.9);
};
function sendEdited(file, caption) {
  if (!liveCount()) { toast('Abhi koi device connected nahi hai', 'bad'); return; }
  handleFiles([file]);
  if (caption) { const old = input.value; input.value = caption; sendText(); input.value = old; syncTyping(); }
  nextEdit();
}
window.__rs = S;
