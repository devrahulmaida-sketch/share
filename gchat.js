// Rahul Share - Google mode: WhatsApp-style 1:1 chat, end-to-end encrypted, via Firebase.
// Normal room mode (app.js) is untouched; this module owns only #gapp.
import { initializeApp } from "https://www.gstatic.com/firebasejs/10.12.2/firebase-app.js";
import { getAuth, GoogleAuthProvider, signInWithPopup, onAuthStateChanged, signOut } from "https://www.gstatic.com/firebasejs/10.12.2/firebase-auth.js";
import { getFirestore, doc, getDoc, setDoc, updateDoc, collection, query, where, orderBy, limit, getDocs, getCountFromServer, addDoc, onSnapshot, serverTimestamp, writeBatch, deleteField } from "https://www.gstatic.com/firebasejs/10.12.2/firebase-firestore.js";

const firebaseConfig = {
  apiKey: "AIzaSyDbuRyiHk7F89GZ0y4J6LpEL3-9ujCeSlI",
  authDomain: "rahul-share.firebaseapp.com",
  projectId: "rahul-share",
  storageBucket: "rahul-share.firebasestorage.app",
  messagingSenderId: "98246876722",
  appId: "1:98246876722:web:c07f4b4282d246ccbfe62b"
};
const app = initializeApp(firebaseConfig);
const auth = getAuth(app);
const db = getFirestore(app);
const provider = new GoogleAuthProvider();
const contactsProvider = new GoogleAuthProvider();
contactsProvider.addScope("https://www.googleapis.com/auth/contacts.readonly");

const $ = (s, r) => (r || document).querySelector(s);
const esc = s => String(s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const linkify = s => s.replace(/(https?:\/\/[^\s<]+)/g, u => `<a href="${u}" target="_blank" rel="noopener" class="glink">${u}</a>`);
const fmtText = t => {
  let s = esc(t);
  s = s.replace(/```([\s\S]+?)```/g, "<code>$1</code>");
  s = s.replace(/`([^`\n]+)`/g, "<code>$1</code>");
  s = s.replace(/\*([^*\n]+)\*/g, "<b>$1</b>");
  s = s.replace(/_([^_\n]+)_/g, "<i>$1</i>");
  s = s.replace(/~([^~\n]+)~/g, "<s>$1</s>");
  return linkify(s);
};
const b64 = buf => btoa(String.fromCharCode(...new Uint8Array(buf)));
const unb64 = s => Uint8Array.from(atob(s), c => c.charCodeAt(0)).buffer;

/* ---------- per-device ECDH keys in IndexedDB ---------- */
function idb() {
  return new Promise((res, rej) => {
    const r = indexedDB.open("gchat-keys", 1);
    r.onupgradeneeded = () => r.result.createObjectStore("keys");
    r.onsuccess = () => res(r.result);
    r.onerror = () => rej(r.error);
  });
}
async function loadOrCreateKeys() {
  const dbi = await idb();
  const tx = dbi.transaction("keys", "readwrite");
  const store = tx.objectStore("keys");
  const existing = await new Promise(res => { const g = store.get("ecdh"); g.onsuccess = () => res(g.result); g.onerror = () => res(null); });
  if (existing) return crypto.subtle.importKey("jwk", existing.privateKey, { name: "ECDH", namedCurve: "P-256" }, false, ["deriveKey"]).then(priv => ({ priv, jwkPub: existing.publicKey }));
  const kp = await crypto.subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, true, ["deriveKey"]);
  const jwkPriv = await crypto.subtle.exportKey("jwk", kp.privateKey);
  const jwkPub = await crypto.subtle.exportKey("jwk", kp.publicKey);
  store.put({ privateKey: jwkPriv, publicKey: jwkPub }, "ecdh");
  return { priv: kp.privateKey, jwkPub };
}
const dmKeyCache = {};
async function dmKey(myPriv, peerPubJwk, a, b) {
  const id = [a, b].sort().join("_");
  if (dmKeyCache[id]) return dmKeyCache[id];
  const pub = await crypto.subtle.importKey("jwk", peerPubJwk, { name: "ECDH", namedCurve: "P-256" }, false, []);
  const key = await crypto.subtle.deriveKey({ name: "ECDH", public: pub }, myPriv, { name: "AES-GCM", length: 256 }, false, ["encrypt", "decrypt"]);
  dmKeyCache[id] = key;
  return key;
}
async function encMsg(key, obj) {
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const ct = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key, new TextEncoder().encode(JSON.stringify(obj)));
  return { iv: b64(iv), ct: b64(ct) };
}
async function decMsg(key, iv, ct) {
  try {
    const pt = await crypto.subtle.decrypt({ name: "AES-GCM", iv: new Uint8Array(unb64(iv)) }, key, unb64(ct));
    return JSON.parse(new TextDecoder().decode(pt));
  } catch (e) { return null; }
}

/* ---------- state ---------- */
const S = {
  user: null, priv: null, myPub: null, accessToken: null,
  screen: "home", chats: [], peers: {}, contacts: null,
  openChat: null, unsubChats: null, unsubMsgs: null, msgs: []
};
const chatIdFor = (a, b) => [a, b].sort().join("_");
const peerUidOf = (c, myUid) => c.members.find(u => u !== myUid) ?? myUid;
const SELF_NAME = "Message yourself (You)";
async function sha256hex(str) { const b = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(str)); return [...new Uint8Array(b)].map(x => x.toString(16).padStart(2, "0")).join(""); }

function toast(msg) {
  let t = $("#gtoast");
  if (!t) { t = document.createElement("div"); t.id = "gtoast"; document.body.appendChild(t); }
  t.textContent = msg; t.classList.add("on");
  clearTimeout(t._h); t._h = setTimeout(() => t.classList.remove("on"), 2600);
}

/* ---------- views ---------- */
function root() { return $("#gapp"); }
function avatarHtml(p, size) {
  size = size || 40;
  if (p && p.photoURL) return `<img class="gav" style="width:${size}px;height:${size}px" src="${esc(p.photoURL)}" alt="" referrerpolicy="no-referrer" />`;
  const name = (p && (p.name || p.email)) || "?";
  const hues = [0, 25, 90, 140, 200, 260, 320];
  let h = 0; for (const c of name) h = (h * 31 + c.charCodeAt(0)) >>> 0;
  const hue = hues[h % hues.length];
  return `<span class="gav gav-letter" style="width:${size}px;height:${size}px;font-size:${Math.round(size * .42)}px;background:hsl(${hue} 45% 42%)">${esc(name.trim()[0].toUpperCase())}</span>`;
}
function fmtTime(ts) {
  if (!ts) return "";
  const d = new Date(ts), now = new Date();
  const sameDay = d.toDateString() === now.toDateString();
  const hh = d.getHours() % 12 || 12, mm = String(d.getMinutes()).padStart(2, "0");
  const ap = d.getHours() < 12 ? "AM" : "PM";
  if (sameDay) return `${hh}:${mm} ${ap}`;
  const yest = new Date(now - 864e5);
  if (d.toDateString() === yest.toDateString()) return "Yesterday";
  return `${d.getDate()}/${d.getMonth() + 1}/${String(d.getFullYear()).slice(2)}`;
}
function fmtDayLabel(ts) {
  const d = new Date(ts), now = new Date();
  if (d.toDateString() === now.toDateString()) return "Aaj";
  const yest = new Date(now - 864e5);
  if (d.toDateString() === yest.toDateString()) return "Kal";
  return `${d.getDate()}/${d.getMonth() + 1}/${d.getFullYear()}`;
}
function readTs(cid) { return +(localStorage.getItem("gchat_read_" + cid) || 0); }
function markRead(cid, ts) { const t = ts || Date.now(); if (t > readTs(cid)) localStorage.setItem("gchat_read_" + cid, String(t)); localStorage.removeItem("gchat_munread_" + cid); if (S.unread) S.unread[cid] = 0; }
function manualUnread(cid) { return localStorage.getItem("gchat_munread_" + cid) === "1"; }

async function peerOf(uid) {
  if (S.peers[uid]) return S.peers[uid];
  let data = null;
  try { const snap = await getDoc(doc(db, "profiles", uid)); if (snap.exists()) data = snap.data(); } catch (e) {}
  if (!data) { try { const snap = await getDoc(doc(db, "users", uid)); if (snap.exists()) data = snap.data(); } catch (e) {} }
  S.peers[uid] = data || { name: "Unknown", email: "" };
  return S.peers[uid];
}
async function togglePin(cid) {
  S.pinned = S.pinned || [];
  const i = S.pinned.indexOf(cid);
  if (i >= 0) S.pinned.splice(i, 1);
  else { if (S.pinned.length >= 3) return toast("Sirf 3 chats pin kar sakte ho"); S.pinned.push(cid); }
  updateDoc(doc(db, "users", S.user.uid), { pinned: S.pinned }).catch(() => {});
  renderHome();
}

async function toggleArchive(cid) {
  S.archived = S.archived || [];
  const i = S.archived.indexOf(cid);
  if (i >= 0) S.archived.splice(i, 1);
  else S.archived.push(cid);
  updateDoc(doc(db, "users", S.user.uid), { archived: S.archived }).catch(() => {});
  if (S.screen === "archived") renderArchived(); else renderHome();
}

async function previewOf(chat) {
  const peerUid = peerUidOf(chat, S.user.uid);
  const peer = await peerOf(peerUid);
  let preview = "";
  if (chat.lastCt && peer.pubKey) {
    const key = await dmKey(S.priv, peer.pubKey, S.user.uid, peerUid);
    const m = await decMsg(key, chat.lastIv, chat.lastCt);
    if (m) preview = (m.kind === "image" ? "📷 " + (m.caption || "Photo") : m.kind === "audio" ? "🎤 Voice message" : m.text) || "";
  }
  return { peer, preview };
}

async function renderHome() {
  S.screen = "home";
  const rows = [];
  for (const c of S.chats) {
    const cid = chatIdFor(c.members[0], c.members[1]);
    const { peer, preview } = await previewOf(c);
    const lastMs = c.lastAt ? c.lastAt.toMillis() : 0;
    const peerUid2 = peerUidOf(c, S.user.uid);
    const isSelf = peerUid2 === S.user.uid;
    const peerTy = !isSelf && c.typing && c.typing[peerUid2] && c.typing[peerUid2].toMillis && (Date.now() - c.typing[peerUid2].toMillis() < 6000);
    const unreadN = (S.unread && S.unread[cid]) || 0;
    const manual = manualUnread(cid);
    const unread = manual || unreadN > 0 || (lastMs > readTs(cid) && c.lastFrom !== S.user.uid);
    const peerReadMs = (c.readBy && c.readBy[peerUid2] && c.readBy[peerUid2].toMillis()) || 0;
    rows.push({ c, cid, peer, preview, lastMs, unread, unreadN, manual, isSelf, typing: !!peerTy, seen: c.lastFrom === S.user.uid && lastMs > 0 && lastMs <= peerReadMs });
  }
  rows.sort((a, b) => { const ap = (S.pinned || []).includes(a.cid) ? 1 : 0, bp = (S.pinned || []).includes(b.cid) ? 1 : 0; return bp - ap || b.lastMs - a.lastMs; });
  const archSet = new Set(S.archived || []);
  const archN = rows.filter(r => archSet.has(r.cid)).length;
  const blockedSet = new Set(S.blocked || []);
  const hiddenMap = S.hidden || {};
  const vrows = rows.filter(r => !archSet.has(r.cid) && !blockedSet.has(peerUidOf(r.c, S.user.uid)) && !(hiddenMap[r.cid] && r.lastMs <= hiddenMap[r.cid]));
  const totalUn = vrows.reduce((n, r) => n + (r.unreadN || (r.manual ? 1 : 0)), 0);
  document.title = totalUn ? `(${totalUn > 99 ? "99+" : totalUn}) Rahul Share` : "Rahul Share";
  root().innerHTML = `
  <div class="gpage">
    <header class="ghead"><b class="gtitle">Rahul Share</b>
      <button class="gicon" id="gSearchBtn" aria-label="Search"><svg viewBox="0 0 24 24"><circle cx="11" cy="11" r="6.5"/><path d="M16 16l5 5"/></svg></button>
      <button class="gicon" id="gMenuBtn" aria-label="Menu"><svg viewBox="0 0 24 24" class="fill"><circle cx="12" cy="5" r="1.8"/><circle cx="12" cy="12" r="1.8"/><circle cx="12" cy="19" r="1.8"/></svg></button>
    </header>
    ${(S.foreignKey || localStorage.getItem("gchat_force_foreign")) ? `<div class="gkeybanner"><span>⚠️ Ye naya device hai: ispe secure-chat key nahi hai, isliye purane encrypted messages yahan nahi khulenge.</span><button id="gKeyReset">Is device ko main banao</button></div>` : ""}
    <div class="gmenupop" id="gMenu" hidden>
      <button id="gStarredBtn">Starred messages</button>
      <button id="gRoomModeBtn">Room banao / code se join karo</button>
      <button id="gSettingsBtn">Settings</button>
      <button id="gSignOut">Sign out</button>
    </div>
    <div class="gsearch" id="gSearchBar" hidden><input id="gSearchInput" placeholder="Search…" autocomplete="off" /></div>
    <div class="gchatlist" id="gChatList">
      ${archN ? `<button class="gchatrow garchrow" id="gArchRow"><span class="grow-main"><span class="grow-top"><b>📥 Archived</b><span class="gtime">${archN}</span></span></span></button>` : ""}
      ${vrows.length ? vrows.map(r => `
        <button class="gchatrow" data-cid="${r.cid}" data-peer="${peerUidOf(r.c, S.user.uid)}">
          ${avatarHtml(r.peer, 48)}
          <span class="grow-main"><span class="grow-top"><b>${esc(r.isSelf ? SELF_NAME : r.peer.name || r.peer.email)}</b><span class="gtime${r.unread ? " new" : ""}">${fmtTime(r.lastMs)}</span>${(S.pinned || []).includes(r.cid) ? '<span class="gpin">📌</span>' : ""}</span>
          <span class="grow-sub"><span class="gprev">${r.typing ? '<span class="gtyping">typing…</span>' : (r.c.lastFrom === S.user.uid ? (r.seen ? '<span class="gticks read">✓✓</span> ' : '<span class="gticks">✓</span> ') : "") + esc(r.preview || "Tap to chat")}</span>${r.unreadN ? `<span class="gunread">${r.unreadN > 99 ? "99+" : r.unreadN}</span>` : r.manual ? '<span class="gunread gdot"></span>' : ""}</span></span>
        </button>`).join("") :
        `<div class="gempty"><p>Abhi koi chat nahi.</p><p class="muted">Neeche 💬 dabao aur Google contacts me se kisi se baat shuru karo.</p></div>`}
    </div>
    <button class="gfab" id="gFab" aria-label="New chat"><svg viewBox="0 0 24 24" class="fill"><path d="M4 4h16a1 1 0 011 1v11a1 1 0 01-1 1H8l-4 4z"/><path d="M8 9h8M8 12.5h5" stroke="#075e54" stroke-width="1.6" fill="none" stroke-linecap="round"/></svg></button>
    <div class="gctxmenu" id="gHomeCtx" hidden><button id="gPinBtn">Pin chat</button><button id="gArchBtn">Archive chat</button><button id="gBlockBtn">Block user</button><button id="gClearBtn">Clear chat</button><button id="gMunreadBtn">Mark as unread</button><button id="gMreadBtn">Mark as read</button><button id="gDelChatBtn">Delete chat</button></div>
  </div>`;
  $("#gFab").onclick = () => renderContacts();
  $("#gSignOut").onclick = async () => { await signOut(auth); };
  $("#gMenuBtn").onclick = () => $("#gMenu").hidden = !$("#gMenu").hidden;
  $("#gStarredBtn").onclick = () => { $("#gMenu").hidden = true; renderStarred(); };
  $("#gRoomModeBtn").onclick = () => { $("#gMenu").hidden = true; openRoomMode(); };
  $("#gSettingsBtn").onclick = () => { $("#gMenu").hidden = true; renderSettings(); };
  $("#gSearchBtn").onclick = () => { const b = $("#gSearchBar"); b.hidden = !b.hidden; if (!b.hidden) $("#gSearchInput").focus(); };
  const kr = $("#gKeyReset");
  if (kr) kr.onclick = resetDeviceKey;
  $("#gSearchInput").oninput = e => {
    const q = e.target.value.toLowerCase();
    document.querySelectorAll(".gchatrow").forEach(r => r.style.display = r.textContent.toLowerCase().includes(q) ? "" : "none");
  };
  document.querySelectorAll(".gchatrow").forEach(r => r.onclick = () => { if (r.dataset.noClick) { delete r.dataset.noClick; return; } openChat(r.dataset.peer); });
  const hctx = $("#gHomeCtx");
  const openHomeCtx = (row, x, y) => {
    row.dataset.noClick = "1";
    hctx.dataset.cid = row.dataset.cid;
    $("#gBlockBtn").style.display = row.dataset.peer === S.user.uid ? "none" : "";
    $("#gPinBtn").textContent = (S.pinned || []).includes(row.dataset.cid) ? "Unpin chat" : "Pin chat";
    $("#gArchBtn").textContent = (S.archived || []).includes(row.dataset.cid) ? "Unarchive chat" : "Archive chat";
    $("#gMreadBtn").style.display = row.querySelector(".gunread") ? "" : "none";
    hctx.hidden = false;
    const page = row.closest(".gpage").getBoundingClientRect();
    const cx = Math.min(Math.max(x - page.left, 8), Math.max(8, page.width - hctx.offsetWidth - 8));
    const cy = Math.min(Math.max(y - page.top, 8), Math.max(8, page.height - hctx.offsetHeight - 8));
    hctx.style.left = cx + "px"; hctx.style.top = cy + "px";
  };
  $("#gPinBtn").onclick = () => { hctx.hidden = true; togglePin(hctx.dataset.cid); };
  $("#gBlockBtn").onclick = () => { hctx.hidden = true; blockByChatId(hctx.dataset.cid); };
  $("#gArchBtn").onclick = () => { hctx.hidden = true; toggleArchive(hctx.dataset.cid); };
  $("#gClearBtn").onclick = () => { hctx.hidden = true; clearChatByCid(hctx.dataset.cid); };
  $("#gDelChatBtn").onclick = () => { hctx.hidden = true; deleteChatByCid(hctx.dataset.cid); };
  $("#gMunreadBtn").onclick = () => { hctx.hidden = true; localStorage.setItem("gchat_munread_" + hctx.dataset.cid, "1"); renderHome(); };
  $("#gMreadBtn").onclick = () => { hctx.hidden = true; markRead(hctx.dataset.cid); renderHome(); };
  const archRow = $("#gArchRow");
  if (archRow) archRow.onclick = () => renderArchived();
  if (!S.homeCtxHooked) {
    S.homeCtxHooked = true;
    document.addEventListener("click", e => { const c = $("#gHomeCtx"); if (c && !c.hidden && !e.target.closest("#gHomeCtx")) c.hidden = true; });
  }
  document.querySelectorAll(".gchatrow").forEach(r => {
    r.oncontextmenu = e => { e.preventDefault(); openHomeCtx(r, e.clientX, e.clientY); };
    let hold = null;
    r.addEventListener("touchstart", e => { const t = e.touches[0]; hold = setTimeout(() => openHomeCtx(r, t.clientX, t.clientY), 600); }, { passive: true });
    r.addEventListener("touchend", () => clearTimeout(hold));
    r.addEventListener("touchmove", () => clearTimeout(hold));
  });
}

async function renderArchived() {
  S.screen = "archived";
  const archSet = new Set(S.archived || []);
  const rows = [];
  for (const c of S.chats) {
    const cid = chatIdFor(c.members[0], c.members[1]);
    if (!archSet.has(cid)) continue;
    const { peer, preview } = await previewOf(c);
    rows.push({ c, cid, peer, preview, lastMs: c.lastAt ? c.lastAt.toMillis() : 0 });
  }
  rows.sort((a, b) => b.lastMs - a.lastMs);
  root().innerHTML = `
  <div class="gpage">
    <header class="ghead"><button class="gicon" id="gBack" aria-label="Back"><svg viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></svg></button><b class="gtitle">Archived</b></header>
    <div class="gchatlist">
      ${rows.length ? rows.map(r => `
        <button class="gchatrow" data-cid="${r.cid}" data-peer="${peerUidOf(r.c, S.user.uid)}">
          ${avatarHtml(r.peer, 48)}
          <span class="grow-main"><span class="grow-top"><b>${esc(r.isSelf ? SELF_NAME : r.peer.name || r.peer.email)}</b><span class="gtime">${fmtTime(r.lastMs)}</span></span>
          <span class="grow-sub"><span class="gprev">${esc(r.preview || "Tap to chat")}</span></span></span>
        </button>`).join("") :
        `<div class="gempty"><p>Koi archived chat nahi.</p></div>`}
    </div>
    <div class="gctxmenu" id="gHomeCtx" hidden><button id="gArchBtn">Unarchive chat</button></div>
  </div>`;
  $("#gBack").onclick = () => { S.screen = "home"; renderHome(); };
  const hctx = $("#gHomeCtx");
  $("#gArchBtn").onclick = () => { hctx.hidden = true; toggleArchive(hctx.dataset.cid); };
  document.querySelectorAll(".gchatrow").forEach(r => {
    r.onclick = () => { if (r.dataset.noClick) { delete r.dataset.noClick; return; } openChat(r.dataset.peer); };
    r.oncontextmenu = e => {
      e.preventDefault();
      r.dataset.noClick = "1";
      hctx.dataset.cid = r.dataset.cid;
      hctx.hidden = false;
      const page = r.closest(".gpage").getBoundingClientRect();
      hctx.style.left = Math.min(Math.max(e.clientX - page.left, 8), Math.max(8, page.width - hctx.offsetWidth - 8)) + "px";
      hctx.style.top = Math.min(Math.max(e.clientY - page.top, 8), Math.max(8, page.height - hctx.offsetHeight - 8)) + "px";
    };
    let hold = null;
    r.addEventListener("touchstart", e => { const t = e.touches[0]; hold = setTimeout(() => { r.dataset.noClick = "1"; hctx.dataset.cid = r.dataset.cid; hctx.hidden = false; const page = r.closest(".gpage").getBoundingClientRect(); hctx.style.left = Math.min(Math.max(t.clientX - page.left, 8), Math.max(8, page.width - hctx.offsetWidth - 8)) + "px"; hctx.style.top = Math.min(Math.max(t.clientY - page.top, 8), Math.max(8, page.height - hctx.offsetHeight - 8)) + "px"; }, 600); }, { passive: true });
    r.addEventListener("touchend", () => clearTimeout(hold));
    r.addEventListener("touchmove", () => clearTimeout(hold));
  });
  document.addEventListener("click", e => { const c = $("#gHomeCtx"); if (c && !c.hidden && !e.target.closest("#gHomeCtx")) c.hidden = true; });
}

function renderProfile() {
  S.screen = "profile";
  const u = S.user;
  const letter = (u.displayName || u.email || "?")[0].toUpperCase();
  const av = u.photoURL ? `<img class="gprofilephoto" src="${esc(u.photoURL)}" alt="photo" />` : `<span class="gprofilephoto" style="background:#00a884;color:#fff;display:flex;align-items:center;justify-content:center;font-size:56px;font-weight:600">${esc(letter)}</span>`;
  root().innerHTML = `
  <div class="gpage">
    <header class="ghead"><button class="gicon" id="gBack" aria-label="Back"><svg viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></svg></button><b class="gtitle">Profile</b></header>
    <div class="gprofile">
      ${av}
      <label>Name</label><p>${esc(u.displayName || "—")}</p>
      <label>About</label><p class="gaboutrow">${esc(S.about || "Hey there! Rahul Share pe hoon 👋")} <button class="gaboutedit" id="gAboutEdit">✏️ Edit</button></p>
      <label>Gmail</label><p>${esc(u.email || "")}</p>
      <p class="muted">🔒 Tumhare messages end-to-end encrypted hain. Ye Gmail hi tumhari Rahul Share ID hai.</p>
    </div>
  </div>`;
  $("#gBack").onclick = () => { S.screen = "home"; renderHome(); };
  $("#gAboutEdit").onclick = () => {
    const cur = S.about || "Hey there! Rahul Share pe hoon 👋";
    const v = prompt("Tumhara About / status:", cur);
    if (v == null) return;
    const about = v.trim().slice(0, 139) || "Hey there! Rahul Share pe hoon 👋";
    updateDoc(doc(db, "profiles", S.user.uid), { about }).catch(() => {});
    updateDoc(doc(db, "users", S.user.uid), { about }).then(() => { S.about = about; renderProfile(); toast("About update ho gaya ✓"); }).catch(() => toast("Save nahi hua"));
  };
}

async function loadContacts() {
  if (S.contacts) return S.contacts;
  if (!S.accessToken) return null;
  let list = [];
  if (S.accessToken) {
    try {
      const r = await fetch("https://people.googleapis.com/v1/people/me/connections?personFields=names,emailAddresses,phoneNumbers,photos&pageSize=1000&sortOrder=FIRST_NAME_ASCENDING", { headers: { Authorization: "Bearer " + S.accessToken } });
      if (!r.ok) return null;
      if (r.ok) {
        const j = await r.json();
        list = (j.connections || []).map(c => ({
          name: (c.names && c.names[0] && c.names[0].displayName) || "",
          email: (c.emailAddresses && c.emailAddresses[0] && c.emailAddresses[0].value || "").toLowerCase(),
          phone: (c.phoneNumbers && c.phoneNumbers[0] && c.phoneNumbers[0].canonicalForm || c.phoneNumbers && c.phoneNumbers[0] && c.phoneNumbers[0].value || ""),
          photo: (c.photos && c.photos[0] && c.photos[0].url) || ""
        })).filter(c => c.name || c.email);
      }
    } catch (e) { /* fall through */ }
  }
  S.contacts = list;
  return list;
}

async function connectContacts() {
  try {
    const res = await signInWithPopup(auth, contactsProvider);
    const cred = GoogleAuthProvider.credentialFromResult(res);
    if (cred && cred.accessToken) { S.accessToken = cred.accessToken; sessionStorage.setItem("gchat_token", cred.accessToken); }
    S.contacts = null;
    renderContacts();
  } catch (e) { if (e && e.code !== "auth/popup-closed-by-user") toast("Contacts permission nahi mili"); }
}

async function renderContacts() {
  S.screen = "contacts";
  root().innerHTML = `
  <div class="gpage">
    <header class="ghead"><button class="gicon" id="gBack" aria-label="Back"><svg viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></svg></button>
      <span class="gheadtext"><b>New chat</b><small id="gContactCount">loading contacts…</small></span></header>
    <div class="gmanual"><input id="gManualEmail" type="email" placeholder="Gmail address se add karo" autocomplete="off" /><button class="gbtn" id="gManualAdd">Add</button></div>
    <div class="gchatlist" id="gContactList"><div class="gempty"><p>Contacts aa rahe hain…</p></div></div>
  </div>`;
  $("#gBack").onclick = () => renderHome();
  $("#gManualAdd").onclick = async () => {
    const email = $("#gManualEmail").value.trim().toLowerCase();
    if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) return toast("Sahi Gmail address daalo");
    const h = await sha256hex(email);
    const ds = await getDoc(doc(db, "directory", h)).catch(() => null);
    if (!ds || !ds.exists()) return toast("Ye Gmail abhi Rahul Share pe nahi hai");
    openChat(ds.data().uid);
  };
  const contacts = await loadContacts();
  if (contacts === null) {
    $("#gContactCount").textContent = "Contacts off hain";
    $("#gContactList").innerHTML =
      `<button class="gchatrow" data-uid="${S.user.uid}">${avatarHtml({ photoURL: S.user.photoURL, name: S.user.name || "Aap" }, 44)}<span class="grow-main"><span class="grow-top"><b>Message yourself</b></span><span class="grow-sub"><span class="gprev">Notes, links, photos — khud ke liye</span></span></span></button>` +
      `<div class="gempty"><p class="muted">Google contacts dikhane ke liye alag se permission chahiye.</p><button class="gbtn" id="gConnectContacts">Google contacts jodo</button><p class="muted" style="margin-top:10px">Ya upar Gmail address se seedha add karo.</p></div>`;
    document.querySelectorAll("#gContactList .gchatrow").forEach(r => r.onclick = () => openChat(r.dataset.uid));
    $("#gConnectContacts").onclick = connectContacts;
    return;
  }
  const byEmail = {};
  await Promise.all(contacts.filter(c => c.email).map(async c => {
    try { const h = await sha256hex(c.email); const ds = await getDoc(doc(db, "directory", h)); if (ds.exists()) byEmail[c.email] = { uid: ds.data().uid }; } catch (e) {}
  }));
  const onApp = [], offApp = [];
  for (const c of contacts) {
    if (c.email && c.email === S.user.email.toLowerCase()) continue;
    (c.email && byEmail[c.email] ? onApp : offApp).push({ ...c, onUid: c.email && byEmail[c.email] && byEmail[c.email].uid });
  }
  $("#gContactCount").textContent = `${onApp.length} on Rahul Share · ${contacts.length} contacts`;
  const row = (c, on) => `
    <button class="gchatrow" ${on ? `data-uid="${c.onUid}"` : "data-off=1"}>
      ${avatarHtml({ photoURL: c.photo, name: c.name || c.email || c.phone }, 44)}
      <span class="grow-main"><span class="grow-top"><b>${esc(c.name || c.email || c.phone)}</b></span>
      <span class="grow-sub"><span class="gprev">${esc(c.email || c.phone || "")}</span></span></span>
      ${on ? "" : '<span class="ginvite">invite</span>'}
    </button>`;
  $("#gContactList").innerHTML =
    `<button class="gchatrow" data-uid="${S.user.uid}">${avatarHtml({ photoURL: S.user.photoURL, name: S.user.name || "Aap" }, 44)}<span class="grow-main"><span class="grow-top"><b>Message yourself</b></span><span class="grow-sub"><span class="gprev">Notes, links, photos — khud ke liye</span></span></span></button>` +
    (onApp.length ? `<div class="gsechead">Rahul Share pe hain</div>${onApp.map(c => row(c, true)).join("")}` : "") +
    (offApp.length ? `<div class="gsechead">Abhi Rahul Share pe nahi</div>${offApp.map(c => row(c, false)).join("")}` : "") +
    (!contacts.length ? `<div class="gempty"><p class="muted">Google contacts nahi mil sake. Upar Gmail address se add karo.</p></div>` : "");
  document.querySelectorAll("#gContactList .gchatrow").forEach(r => r.onclick = () => {
    if (r.dataset.off) { toast("Ye abhi Rahul Share pe nahi hai. Unhe share.rahulmaida.com bhejo!"); return; }
    openChat(r.dataset.uid);
  });
}

function updatePeerStatus() {
  const el = $("#gPeerStatus");
  if (!el || !S.openChat) return;
  if (S.openChat.peerUid === S.user.uid) { el.textContent = S.openChat.peer.email || ""; el.classList.remove("typing"); return; }
  const t = S.chatLive && S.chatLive.typing && S.chatLive.typing[S.openChat.peerUid];
  if (t && Date.now() - t.toMillis() < 6000) {
    el.textContent = "typing…"; el.classList.add("typing");
    clearTimeout(S.typingTimer); S.typingTimer = setTimeout(updatePeerStatus, 6200);
    return;
  }
  el.classList.remove("typing");
  const la = S.peerLive && S.peerLive.lastActive;
  if (la && Date.now() - la.toMillis() < 45000) el.textContent = "online";
  else if (la) el.textContent = "last seen " + fmtTime(la.toMillis());
  else el.textContent = S.openChat.peer.email || "";
}

async function openChat(peerUid) {
  const cid = chatIdFor(S.user.uid, peerUid);
  const cref = doc(db, "chats", cid);
  let csnap = null;
  try { csnap = await getDoc(cref); } catch (e) { csnap = null; }
  if (!csnap || !csnap.exists()) {
    await setDoc(cref, { members: [S.user.uid, peerUid].sort(), createdAt: serverTimestamp(), lastAt: null, lastFrom: null, lastIv: null, lastCt: null });
  }
  const peer = await peerOf(peerUid);
  S.openChat = { cid, peerUid, peer };
  S.selecting = false;
  S.selected = new Set();
  S.unreadFrom = readTs(cid);
  renderChat();
  if (S.unsubMsgs) S.unsubMsgs();
  const mq = query(collection(db, "chats", cid, "msgs"), orderBy("ts", "asc"), limit(200));
  if (S.unsubPeer) S.unsubPeer();
  S.unsubPeer = onSnapshot(doc(db, "profiles", peerUid), d => { S.peerLive = d.exists() ? d.data() : null; updatePeerStatus(); });
  if (S.unsubChatDoc) S.unsubChatDoc();
  S.unsubChatDoc = onSnapshot(doc(db, "chats", cid), d => {
    const prevRead = S.chatLive && S.chatLive.readBy && S.chatLive.readBy[peerUid];
    const prevPin = S.chatLive && S.chatLive.pinnedMid;
    S.chatLive = d.exists() ? d.data() : null;
    updatePeerStatus();
    const nowRead = S.chatLive && S.chatLive.readBy && S.chatLive.readBy[peerUid];
    if (prevPin !== (S.chatLive && S.chatLive.pinnedMid)) renderBubbles();
    if ((!prevRead && nowRead) || (prevRead && nowRead && nowRead.toMillis() !== prevRead.toMillis())) renderBubbles();
  });
  clearInterval(S.statusTimer);
  S.statusTimer = setInterval(updatePeerStatus, 30000);
  updateDoc(cref, { ["readBy." + S.user.uid]: serverTimestamp() }).catch(() => {});
  S.unsubMsgs = onSnapshot(mq, async snap => {
    try {
      let key = null;
      if (S.openChat.peer.pubKey) { try { key = await dmKey(S.priv, S.openChat.peer.pubKey, S.user.uid, peerUid); } catch (e) { key = null; } }
      const out = [];
      for (const d of snap.docs) {
        try {
          const m = d.data();
          const dec = m.deleted ? null : (key ? await decMsg(key, m.iv, m.ct) : null);
          out.push({ id: d.id, from: m.from, ts: m.ts ? m.ts.toMillis() : Date.now(), m: dec, deleted: !!m.deleted, reactions: m.reactions || {}, stars: m.stars || {} });
        } catch (e) { /* ek kharab message poore chat ko roke nahi */ }
      }
      S.msgs = out;
      renderBubbles();
      const lastM = out[out.length - 1];
      if (lastM) markRead(cid, lastM.ts);
      if (lastM && lastM.from !== S.user.uid) {
        const rb = S.chatLive && S.chatLive.readBy && S.chatLive.readBy[S.user.uid];
        if (!rb || rb.toMillis() < lastM.ts) {
          updateDoc(doc(db, "chats", cid), { ["readBy." + S.user.uid]: serverTimestamp() }).catch(() => {});
        }
      }
    } catch (e) {
      const el = $("#gMsgs");
      if (el && !el.children.length) el.innerHTML = '<div class="gempty"><p class="muted">Messages load nahi hue: ' + esc(String(e && e.message || e)) + "</p></div>";
    }
  }, err => {
    const el = $("#gMsgs");
    if (el && !el.children.length) el.innerHTML = '<div class="gempty"><p class="muted">Listener error: ' + esc(String(err && err.code || err)) + "</p></div>";
  });
}

function renderChat() {
  S.screen = "chat";
  const p = S.openChat.peer;
  root().innerHTML = `
  <div class="gpage gchatpage">
    <header class="ghead"><button class="gicon" id="gBack" aria-label="Back"><svg viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></svg></button>
      <span class="gheadtap" id="gHeadInfo" role="button" aria-label="Contact info">${avatarHtml(p, 38)}
      <span class="gheadtext"><b>${esc(S.openChat.peerUid === S.user.uid ? SELF_NAME : p.name || p.email)}</b><small id="gPeerStatus">${esc(p.email || "")}</small></span></span><button class="gicon" id="gDmSearchBtn" aria-label="Search"><svg viewBox="0 0 24 24"><circle cx="11" cy="11" r="6.5"/><path d="M16 16l5 5"/></svg></button><button class="gicon" id="gChatMenuBtn" aria-label="More options"><svg viewBox="0 0 24 24"><circle cx="12" cy="5" r="2"/><circle cx="12" cy="12" r="2"/><circle cx="12" cy="19" r="2"/></svg></button></header>
    <div class="gencnote">🔒 Messages end-to-end encrypted hain. Sirf tum dono padh sakte ho.</div>
    <button class="gpinbar" id="gPinBar" hidden></button>
    <div class="gdmsearch" id="gDmSearch" hidden><input id="gDmSearchInput" placeholder="Chat mein search…" autocomplete="off" /><span class="gdmcount" id="gDmCount"></span><button class="gicon dark" id="gDmPrev" aria-label="Previous"><svg viewBox="0 0 24 24"><path d="M6 15l6-6 6 6"/></svg></button><button class="gicon dark" id="gDmNext" aria-label="Next"><svg viewBox="0 0 24 24"><path d="M6 9l6 6 6-6"/></svg></button></div>
    <main class="gmsgs" id="gMsgs"></main>
    <div class="greplybar" id="gReplyBar" hidden><span class="greplyinfo"><b id="gReplyName"></b><span id="gReplyText"></span></span><button class="gicon dark" id="gReplyCancel" aria-label="Cancel reply"><svg viewBox="0 0 24 24"><path d="M6 6l12 12M18 6L6 18"/></svg></button></div>
    <footer class="gcomposer">
      <div class="ginputpill">
        <button class="gicon dark" id="gEmoji" aria-label="Emoji"><svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"/><path d="M9 10h.01M15 10h.01M8.5 14a5.2 5.2 0 007 0"/></svg></button>
        <textarea id="gInput" rows="1" placeholder="Message" autocomplete="off" enterkeyhint="send"></textarea>
        <button class="gicon dark" id="gAttach" aria-label="Photo"><svg viewBox="0 0 24 24"><path d="M19 11.5l-7 7a4.6 4.6 0 01-6.5-6.5l8-8a3 3 0 014.3 4.3l-8 8a1.4 1.4 0 01-2-2l7-7"/></svg></button>
        <button class="gicon dark" id="gCam" aria-label="Camera"><svg viewBox="0 0 24 24"><path d="M4 7h3l2-2h6l2 2h3a1 1 0 011 1v11a1 1 0 01-1 1H4a1 1 0 01-1-1V8a1 1 0 011-1z" fill="none" stroke="currentColor" stroke-width="1.8"/><circle cx="12" cy="13" r="3.5" fill="none" stroke="currentColor" stroke-width="1.8"/></svg></button>
      </div>
      <button class="gsend" id="gSend" aria-label="Send" hidden><svg viewBox="0 0 24 24" class="fill"><path d="M3 20.5V3.5L21.5 12z"/></svg></button>
      <button class="gsend" id="gMic" aria-label="Voice message"><svg viewBox="0 0 24 24" class="fill"><path d="M12 2a3 3 0 00-3 3v6a3 3 0 106 0V5a3 3 0 00-3-3zM5 11a7 7 0 006 6.93V20h2v-2.07A7 7 0 0019 11h-2a5 5 0 01-10 0z"/></svg></button>
    </footer>
    <div class="gctxmenu" id="gCtxMenu" hidden><button id="gCtxReact">React</button><button id="gCtxReply">Reply</button><button id="gCtxSelect">Select</button><button id="gCtxFwd">Forward</button><button id="gCtxStar">Star</button><button id="gCtxPin">Pin</button><button id="gCtxCopy">Copy</button><button id="gCtxInfo">Info</button><button id="gCtxDelete">Delete</button></div>
    <div class="greactbar" id="gReactBar" hidden></div>
    <div class="ginfocard" id="gInfoCard" hidden></div>
    <div class="ginfocard" id="gFwdCard" hidden></div>
    <div class="ginfocard" id="gCapCard" hidden></div>
    <div class="ginfocard" id="gMediaView" hidden></div>
    <div class="gctxmenu" id="gChatMenu" hidden><button id="gCmContact">View contact</button><button id="gCmMedia">Media</button><button id="gCmWall">Wallpaper</button><button id="gExportBtn">Export chat</button><button id="gCmClear">Clear chat</button></div>
    <div class="gemojipanel" id="gEmojiPanel" hidden></div>
    <button class="gscrolldown" id="gScrollDown" hidden aria-label="Scroll to bottom"><svg viewBox="0 0 24 24"><path d="M12 16l-6-6h12z"/></svg></button>
    <input id="gPhoto" type="file" accept="image/*" hidden />
    <input id="gCamInput" type="file" accept="image/*" capture="environment" hidden />
  </div>`;
  if ((S.blocked || []).includes(S.openChat.peerUid)) {
    const comp = document.querySelector(".gcomposer");
    if (comp) comp.outerHTML = `<div class="gblockbar"><span>Tumne ${esc(p.name || p.email)} ko block kiya hai.</span><button class="gbtn" id="gUnblockBar">Unblock</button></div>`;
    $("#gUnblockBar").onclick = async () => { await toggleBlock(S.openChat.peerUid); toast("Unblock ho gaya ✓"); renderChat(); };
  }
  $("#gBack").onclick = () => {
    if (S.unsubMsgs) S.unsubMsgs();
    if (S.unsubPeer) S.unsubPeer();
    if (S.unsubChatDoc) S.unsubChatDoc();
    clearInterval(S.statusTimer);
    S.openChat = null; renderHome();
  };
  $("#gHeadInfo").onclick = () => { if (!S.selecting) renderPeerInfo(); };
  $("#gChatMenuBtn").onclick = e => { e.stopPropagation(); const m = $("#gChatMenu"); m.hidden = !m.hidden; };
  $("#gExportBtn").onclick = () => { $("#gChatMenu").hidden = true; exportChat(); };
  $("#gCmContact").onclick = () => { $("#gChatMenu").hidden = true; renderPeerInfo(); };
  $("#gCmMedia").onclick = () => { $("#gChatMenu").hidden = true; renderPeerMedia(); };
  $("#gCmWall").onclick = () => { $("#gChatMenu").hidden = true; renderWallpaper(); };
  $("#gCmClear").onclick = () => { $("#gChatMenu").hidden = true; if (S.openChat) clearChatByCid(S.openChat.cid); };
  if (!S.chatMenuHooked) { S.chatMenuHooked = true; document.addEventListener("click", e => { const m = $("#gChatMenu"); if (m && !m.hidden && !e.target.closest("#gChatMenu") && !e.target.closest("#gChatMenuBtn")) m.hidden = true; }); }
  $("#gSend").onclick = sendText;
  $("#gMic").onclick = toggleVoice;
  const EMOJIS = "😀 😁 😂 🤣 😊 😇 🙂 😉 😍 😘 😜 🤪 🤔 🤨 😐 😴 😌 😎 🤩 🥳 😢 😭 😤 😠 🤯 😳 🥺 😬 🙄 😏 😷 🤒 🤕 🤢 🤮 🥵 🥶 😱 😨 😰 😥 🤗 🤫 🤥 😶 🙃 😔 😪 🤐 🤑 😋 😛 😝 🤭 😅 😆 😹 🙏 👍 👎 👊 ✊ 🤝 👏 🙌 💪 ☝️ 👆 👇 👈 👉 ✌️ 🤞 🤟 🤘 👌 🖐️ ✋ ❤️ 🧡 💛 💚 💙 💜 🖤 🤍 💔 💕 💖 💯 🔥 ✨ 🎉 🎂 🎁 ⚡ 🌟 ⭐ 🌈 ☀️ 🌙 🍕 🍔 🍟 ☕ 🏏 ⚽ 🏆 🚀 💻 📱 🎧 🎵 ✔️ ✅ ❌".split(" ");
  const panel = $("#gEmojiPanel");
  panel.innerHTML = EMOJIS.map(em => `<button type="button" class="gemoji">${em}</button>`).join("");
  $("#gEmoji").onclick = () => { panel.hidden = !panel.hidden; };
  panel.onclick = e => {
    const b = e.target.closest(".gemoji"); if (!b) return;
    const inp = $("#gInput");
    const s = inp.selectionStart ?? inp.value.length, t = inp.selectionEnd ?? s;
    inp.value = inp.value.slice(0, s) + b.textContent + inp.value.slice(t);
    inp.selectionStart = inp.selectionEnd = s + b.textContent.length;
    inp.focus(); inp.dispatchEvent(new Event("input"));
  };
  document.addEventListener("click", e => { if (!panel.hidden && !e.target.closest("#gEmojiPanel") && !e.target.closest("#gEmoji")) panel.hidden = true; });
  const syncComposerBtns = () => { const has = $("#gInput").value.trim().length > 0; $("#gSend").hidden = !has; $("#gMic").hidden = has; const comp = document.querySelector(".gcomposer"); if (comp) comp.classList.toggle("typing", has); };
  const autoGrow = () => { const t = $("#gInput"); t.style.height = "auto"; t.style.height = Math.min(t.scrollHeight, 110) + "px"; };
  $("#gInput").addEventListener("input", () => { syncComposerBtns(); autoGrow(); });
  syncComposerBtns();
  $("#gInput").addEventListener("keydown", e => { if (e.key === "Enter" && !e.shiftKey && localStorage.getItem("gchat_enter_send") !== "0") { e.preventDefault(); sendText(); } });
  let lastTypeSent = 0;
  $("#gInput").addEventListener("input", () => {
    const now = Date.now();
    if (now - lastTypeSent > 2500 && S.openChat) {
      lastTypeSent = now;
      updateDoc(doc(db, "chats", S.openChat.cid), { ["typing." + S.user.uid]: serverTimestamp() }).catch(() => {});
    }
  });
  $("#gAttach").onclick = () => $("#gPhoto").click();
  $("#gCam").onclick = () => $("#gCamInput").click();
  $("#gCamInput").onchange = e => { if (e.target.files[0]) sendImage(e.target.files[0]); e.target.value = ""; };
  $("#gPhoto").onchange = e => { if (e.target.files[0]) previewImage(e.target.files[0]); e.target.value = ""; };
  const dmBar = $("#gDmSearch"), dmInp = $("#gDmSearchInput");
  S.dmIdx = -1;
  const dmApply = () => {
    const q = dmInp.value.trim().toLowerCase();
    const bubbles = [...document.querySelectorAll("#gMsgs .gbubble")];
    S.dmMatches = [];
    bubbles.forEach(b => { b.classList.remove("hl", "hlcur"); if (q && b.textContent.toLowerCase().includes(q)) { b.classList.add("hl"); S.dmMatches.push(b); } });
    $("#gDmCount").textContent = q ? (S.dmMatches.length ? S.dmMatches.length + " mila" : "0 mila") : "";
    S.dmIdx = -1;
  };
  S.dmApply = dmApply;
  const dmJump = d => {
    if (!S.dmMatches || !S.dmMatches.length) return;
    S.dmIdx = (S.dmIdx + d + S.dmMatches.length) % S.dmMatches.length;
    S.dmMatches.forEach(b => b.classList.remove("hlcur"));
    const b = S.dmMatches[S.dmIdx];
    b.classList.add("hlcur");
    b.scrollIntoView({ block: "center" });
  };
  $("#gDmSearchBtn").onclick = () => { dmBar.hidden = !dmBar.hidden; if (!dmBar.hidden) { dmInp.focus(); } else { dmInp.value = ""; dmApply(); } };
  dmInp.addEventListener("input", dmApply);
  dmInp.addEventListener("keydown", e => { if (e.key === "Enter") { e.preventDefault(); dmJump(1); } });
  $("#gDmNext").onclick = () => dmJump(1);
  $("#gDmPrev").onclick = () => dmJump(-1);
  const clearReply = () => { S.reply = null; $("#gReplyBar").hidden = true; };
  $("#gReplyCancel").onclick = clearReply;
  S.clearReply = clearReply;
  S.setReply = x => {
    const t = x.m ? (x.m.kind === "image" ? "📷 " + (x.m.caption || "Photo") : x.m.kind === "audio" ? "🎤 Voice message" : (x.m.text || "").slice(0, 90)) : "";
    S.reply = { name: x.from === S.user.uid ? "Tum" : (S.openChat.peer.name || "Dost"), t, id: x.id };
    $("#gReplyName").textContent = S.reply.name;
    $("#gReplyText").textContent = t;
    $("#gReplyBar").hidden = false;
    $("#gInput").focus();
  };
  renderBubbles();
}

async function toggleBlock(uid) {
  const cur = new Set(S.blocked || []);
  if (cur.has(uid)) cur.delete(uid); else cur.add(uid);
  S.blocked = [...cur];
  await updateDoc(doc(db, "users", S.user.uid), { blocked: S.blocked }).catch(() => {});
  renderHome();
}
async function clearChatByCid(cid) {
  const ok = confirm("Is chat ke saare messages delete ho jayenge (dono ke liye). Chat rahegi, messages nahi. Clear karein?");
  if (!ok) return;
  try {
    for (const sub of ["msgs", "chunks"]) {
      const snap = await getDocs(query(collection(db, "chats", cid, sub), limit(500)));
      if (!snap.docs.length) continue;
      const batch = writeBatch(db);
      snap.docs.forEach(d => batch.delete(d.ref));
      await batch.commit();
    }
    await updateDoc(doc(db, "chats", cid), { lastAt: null, lastFrom: null, lastIv: null, lastCt: null });
    toast("Chat clear ho gaya ✓");
  } catch (e) { toast("Clear nahi hua"); }
  if (S.screen !== "chat") renderHome();
}
async function deleteChatByCid(cid) {
  const ok = confirm("Ye chat tumhari list se hat jayegi. Naya message aane pe chat wapas aa jayegi. Delete karein?");
  if (!ok) return;
  S.hidden = S.hidden || {};
  const now = Date.now();
  S.hidden[cid] = now;
  const upd = {}; upd["hidden." + cid] = now;
  await updateDoc(doc(db, "users", S.user.uid), upd).catch(() => {});
  toast("Chat delete ho gaya ✓");
  renderHome();
}
async function blockByChatId(cid) {
  const c = (S.chats || []).find(x => chatIdFor(x.members[0], x.members[1]) === cid);
  if (!c) return;
  const uid = peerUidOf(c, S.user.uid);
  const peer = await peerOf(uid);
  if (!confirm(`${peer.name || peer.email} ko block karein? Wo tumhe is app pe message nahi bhej payenge (unke messages yahan nahi dikhenge).`)) return;
  await toggleBlock(uid);
  toast("Block kar diya 🚫");
}
function openRoomMode() {
  hideGApp();
  const lobby = $("#lobby");
  if (lobby && !$("#gBackToChats")) {
    const back = document.createElement("button");
    back.id = "gBackToChats"; back.className = "gbtn gbackchats";
    back.textContent = "← Chats pe wapas (Google mode)";
    back.onclick = () => { back.remove(); showGApp(); };
    lobby.prepend(back);
  }
}

function renderSettings() {
  S.screen = "settings";
  const enterOn = localStorage.getItem("gchat_enter_send") !== "0";
  root().innerHTML = `
  <div class="gpage">
    <header class="ghead"><button class="gicon" id="gBack" aria-label="Back"><svg viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></svg></button><b class="gtitle">Settings</b></header>
    <div class="gchatlist">
      <button class="gchatrow" id="gSetProfile">${avatarHtml({ photoURL: S.user.photoURL, name: S.user.name || "Aap" }, 48)}<span class="grow-main"><span class="grow-top"><b>${esc(S.user.name || "Profile")}</b></span><span class="grow-sub"><span class="gprev">${esc(S.about || "Hey there! Rahul Share pe hoon 👋")}</span></span></span></button>
      <button class="gchatrow" id="gSetWall"><span class="grow-main"><span class="grow-top"><b>🎨 Chat wallpaper</b></span><span class="grow-sub"><span class="gprev">Chat background badlo</span></span></span></button>
      <button class="gchatrow" id="gSetEnterSend"><span class="grow-main"><span class="grow-top"><b>↩️ Enter se send</b></span><span class="grow-sub"><span class="gprev" id="gEnterState">${enterOn ? "ON — Enter message bhejega" : "OFF — Enter nayi line banayega"}</span></span></span></button>
      <button class="gchatrow" id="gSetBlocked"><span class="grow-main"><span class="grow-top"><b>🚫 Blocked users</b></span><span class="grow-sub"><span class="gprev">${(S.blocked || []).length} blocked</span></span></span></button>
      <button class="gchatrow" id="gSetSecurity"><span class="grow-main"><span class="grow-top"><b>🔐 Security</b></span><span class="grow-sub"><span class="gprev">Encryption aur device key</span></span></span></button>
    </div>
  </div>`;
  $("#gBack").onclick = () => { S.screen = "home"; renderHome(); };
  $("#gSetProfile").onclick = renderProfile;
  $("#gSetWall").onclick = renderWallpaper;
  $("#gSetBlocked").onclick = renderBlocked;
  $("#gSetSecurity").onclick = renderSecurity;
  $("#gSetEnterSend").onclick = () => {
    const cur = localStorage.getItem("gchat_enter_send") !== "0";
    localStorage.setItem("gchat_enter_send", cur ? "0" : "1");
    $("#gEnterState").textContent = cur ? "OFF — Enter nayi line banayega" : "ON — Enter message bhejega";
    toast(cur ? "Ab Enter nayi line banayega" : "Ab Enter message bhejega ✓");
  };
}

function renderSecurity() {
  S.screen = "security";
  const foreign = S.foreignKey || localStorage.getItem("gchat_force_foreign");
  root().innerHTML = `
  <div class="gpage">
    <header class="ghead"><button class="gicon" id="gBack" aria-label="Back"><svg viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></svg></button><b class="gtitle">Security</b></header>
    <div class="gchatlist" style="padding:16px">
      <p>🔒 Chats end-to-end encrypted hain. Text, photos aur voice notes sirf chat mein shaamil logon ke devices pe khulte hain.</p>
      <p class="muted">Har device ki apni encryption key hoti hai. Naye device pe purane encrypted messages tab tak nahi khulte jab tak us device ko main na banaya jaye.</p>
      <p>${foreign ? "⚠️ Ye device abhi main device nahi hai — ispe purane encrypted messages nahi khulenge." : "✅ Ye device main device hai — iski key se messages khulte hain."}</p>
      ${foreign ? `<button class="gbtn" id="gSecKeyReset">Is device ko main banao</button>` : ""}
    </div>
  </div>`;
  $("#gBack").onclick = renderSettings;
  const kr = $("#gSecKeyReset"); if (kr) kr.onclick = resetDeviceKey;
}

async function renderBlocked() {
  S.screen = "blocked";
  const list = [];
  for (const uid of (S.blocked || [])) list.push(await peerOf(uid).then(p => ({ uid, p })));
  root().innerHTML = `
  <div class="gpage">
    <header class="ghead"><button class="gicon" id="gBack" aria-label="Back"><svg viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></svg></button><b class="gtitle">Blocked users</b></header>
    <div class="gchatlist">
      ${list.length ? list.map(x => `
        <div class="gchatrow" style="cursor:default">
          ${avatarHtml(x.p, 48)}
          <span class="grow-main"><span class="grow-top"><b>${esc(x.p.name || x.p.email)}</b></span><span class="grow-sub"><span class="gprev">${esc(x.p.email || "")}</span></span></span>
          <button class="gunblock" data-uid="${x.uid}">Unblock</button>
        </div>`).join("") : `<div class="gempty"><p>Koi blocked user nahi.</p></div>`}
    </div>
  </div>`;
  $("#gBack").onclick = () => { S.screen = "home"; renderHome(); };
  document.querySelectorAll(".gunblock").forEach(b => b.onclick = async () => { await toggleBlock(b.dataset.uid); toast("Unblock ho gaya ✓"); renderBlocked(); });
}

function renderWallpaper() {
  S.screen = "wallpaper";
  const cur = localStorage.getItem("gchat_wall") || "default";
  const opts = [
    ["default", "Doodle (default)", ""],
    ["#efeae2", "Simple cream", "#efeae2"],
    ["#d7e8d4", "Hara", "#d7e8d4"],
    ["#d4e5f7", "Neela", "#d4e5f7"],
    ["#f7dcd4", "Gulabi", "#f7dcd4"],
    ["#e7dff5", "Baingani", "#e7dff5"],
    ["#0b141a", "Dark", "#0b141a"]
  ];
  root().innerHTML = `
  <div class="gpage">
    <header class="ghead"><button class="gicon" id="gBack" aria-label="Back"><svg viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></svg></button><b class="gtitle">Chat wallpaper</b></header>
    <div class="gwalls">${opts.map(o => `<button class="gwall${cur === o[0] ? " sel" : ""}" data-wall="${o[0]}">${o[2] ? `<span class="gswatch" style="background:${o[2]}"></span>` : `<span class="gswatch gdoodle"></span>`}<span>${o[1]}</span></button>`).join("")}</div>
    <p class="muted" style="padding:0 16px">Wallpaper sirf is device pe lagta hai.</p>
  </div>`;
  $("#gBack").onclick = () => { if (S.openChat) openChat(S.openChat.peerUid); else { S.screen = "home"; renderHome(); } };
  document.querySelectorAll(".gwall").forEach(b => b.onclick = () => {
    if (b.dataset.wall === "default") localStorage.removeItem("gchat_wall"); else localStorage.setItem("gchat_wall", b.dataset.wall);
    renderWallpaper();
    toast("Wallpaper set ✓");
  });
}
function applyWallpaper() {
  const el = $("#gMsgs");
  if (!el) return;
  const w = localStorage.getItem("gchat_wall");
  if (!w) { el.style.backgroundImage = ""; el.style.backgroundColor = ""; return; }
  el.style.backgroundImage = "none";
  el.style.backgroundColor = w;
}

function renderBubbles() {
  S._dividerShown = false;
  const el = $("#gMsgs");
  if (!el || !S.openChat) return;
  applyWallpaper();
  let lastDay = "";
  const peerReadMs = (S.chatLive && S.chatLive.readBy && S.chatLive.readBy[S.openChat.peerUid] && S.chatLive.readBy[S.openChat.peerUid].toMillis()) || 0;
  const delMe = new Set(JSON.parse(localStorage.getItem("gchat_delme_" + S.openChat.cid) || "[]"));
  el.innerHTML = S.msgs.filter(x => !delMe.has(x.id)).map(x => {
    const day = new Date(x.ts).toDateString();
    let sep = day !== lastDay ? `<div class="gday"><span>${fmtDayLabel(x.ts)}</span></div>` : "";
    lastDay = day;
    const mine = x.from === S.user.uid;
    if (!S._dividerShown && S.unreadFrom && x.ts > S.unreadFrom && !mine && x.ts > 60000) {
      sep += `<div class="gunreaddiv"><span>Naye messages</span></div>`;
      S._dividerShown = true;
    }
    const ticks = mine ? (x.ts <= peerReadMs ? ' <span class="gticks read">✓✓</span>' : ' <span class="gticks">✓</span>') : "";
    if (x.deleted) {
      return sep + `<div class="gbubble deleted ${mine ? "me" : "them"}"><span class="muted">🚫 Ye message delete kar diya gaya</span><span class="gmeta">${fmtTime(x.ts)}</span></div>`;
    }
    return sep + `
    <div class="gbubble ${mine ? "me" : "them"}" data-mid="${x.id}" data-ts="${x.ts}">
      ${(() => { const ev = Object.values(x.reactions || {}); return ev.length ? `<span class="greaction">${[...new Set(ev)].join("")}${ev.length > 1 ? " " + ev.length : ""}</span>` : ""; })()}
      ${x.m && x.m.fwd ? '<div class="gfwd">↪ Forwarded</div>' : ""}
      ${x.m && x.m.r ? `<div class="gquote"${x.m.r.id ? ` data-qid="${esc(x.m.r.id)}"` : ""}><b>${esc(x.m.r.n || "")}</b><span>${esc(x.m.r.t || "")}</span></div>` : ""}
      ${x.m ? (x.m.kind === "image" ? `<img class="gmsgimg" src="${esc(x.m.dataUrl)}" alt="photo" />${x.m.caption ? `<span class="gcap">${fmtText(x.m.caption)}</span>` : ""}` : x.m.kind === "audio" ? `<span class="gaudio"><span class="gplay">▶</span><audio controls preload="metadata" src="${esc(x.m.dataUrl)}"></audio><span class="gdur">${x.m.dur || 0}s</span><button class="gspeed" type="button">1x</button></span>` : `<span>${fmtText(x.m.text || "")}</span>`) : '<span class="muted">[decrypt nahi hua]</span>'}
      <span class="gmeta">${x.stars && x.stars[S.user.uid] ? '<span class="gstar">★</span> ' : ""}${fmtTime(x.ts)}${ticks}</span>
    </div>`;
  }).join("");
  const nearBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 220;
  if (nearBottom || S.forceScroll) { el.scrollTop = el.scrollHeight; S.forceScroll = false; }
  const sd = $("#gScrollDown");
  if (sd) {
    sd.hidden = nearBottom;
    if (!sd.dataset.hooked) {
      sd.dataset.hooked = "1";
      sd.onclick = () => { el.scrollTop = el.scrollHeight; sd.hidden = true; };
      el.addEventListener("scroll", () => {
        const nb = el.scrollHeight - el.scrollTop - el.clientHeight < 220;
        sd.hidden = nb;
      });
    }
  }
  if (S.dmApply && $("#gDmSearch") && !$("#gDmSearch").hidden && $("#gDmSearchInput").value.trim()) S.dmApply();
  const pinBar = $("#gPinBar");
  if (pinBar) {
    const pmid = S.chatLive && S.chatLive.pinnedMid;
    const pm = pmid && S.msgs.find(mm => mm.id === pmid && !mm.deleted);
    if (pm) {
      pinBar.hidden = false;
      const ptxt = pm.m ? (pm.m.kind === "image" ? "📷 " + (pm.m.caption || "Photo") : pm.m.kind === "audio" ? "🎤 Voice message" : (pm.m.text || "").slice(0, 60)) : "";
      pinBar.innerHTML = `<span class="gpinbar-t">📌 <b>${esc(pm.from === S.user.uid ? "Tum" : (S.openChat.peer.name || "Dost"))}</b> ${esc(ptxt)}</span>`;
      pinBar.onclick = () => {
        const t = el.querySelector('.gbubble[data-mid="' + pmid + '"]');
        if (t) { t.scrollIntoView({ block: "center" }); t.classList.add("hlcur"); setTimeout(() => t.classList.remove("hlcur"), 1600); }
      };
    } else pinBar.hidden = true;
  }
  const ctx = $("#gCtxMenu");
  const openCtx = (b, x, y) => {
    const m = S.msgs.find(mm => mm.id === b.dataset.mid);
    if (!m) return;
    ctx.dataset.mid = b.dataset.mid;
    ctx.dataset.ts = b.dataset.ts;
    const mine2 = m.from === S.user.uid;
    $("#gCtxDelete").hidden = m.deleted;
    $("#gCtxReply").hidden = m.deleted;
    $("#gCtxFwd").hidden = m.deleted;
    $("#gCtxStar").hidden = m.deleted;
    $("#gCtxStar").textContent = (m.stars && m.stars[S.user.uid]) ? "Unstar" : "Star";
    $("#gCtxPin").hidden = m.deleted;
    $("#gCtxPin").textContent = (S.chatLive && S.chatLive.pinnedMid === ctx.dataset.mid) ? "Unpin" : "Pin";
    $("#gCtxCopy").hidden = m.deleted || !m.m || m.m.kind !== "text";
    $("#gCtxInfo").hidden = !mine2 || m.deleted;
    $("#gCtxReact").hidden = m.deleted;
    ctx.hidden = false;
    const pw = ctx.offsetWidth, ph = ctx.offsetHeight;
    const page = b.closest(".gpage").getBoundingClientRect();
    const cx = Math.min(Math.max(x - page.left, 8), Math.max(8, page.width - pw - 8));
    const cy = Math.min(Math.max(y - page.top, 8), Math.max(8, page.height - ph - 8));
    ctx.style.left = cx + "px";
    ctx.style.top = cy + "px";
  };
  if (!S.ctxHooked) {
    S.ctxHooked = true;
    document.addEventListener("click", e => {
      const c = $("#gCtxMenu"); if (c && !c.hidden && !e.target.closest("#gCtxMenu")) c.hidden = true;
      const rb = $("#gReactBar"); if (rb && !rb.hidden && !e.target.closest("#gReactBar") && !e.target.closest("#gCtxMenu")) rb.hidden = true;
    });
  }
  const rbar = $("#gReactBar");
  if (rbar && !rbar.dataset.built) {
    rbar.dataset.built = "1";
    ["👍", "❤️", "😂", "😮", "😢", "🙏"].forEach(em => {
      const bb = document.createElement("button");
      bb.textContent = em; bb.className = "greactbtn";
      bb.onclick = () => { rbar.hidden = true; toggleReact(ctx.dataset.mid, em); };
      rbar.appendChild(bb);
    });
  }
  $("#gCtxReact").onclick = () => {
    rbar.hidden = false;
    rbar.style.left = ctx.style.left;
    rbar.style.top = ctx.style.top;
    ctx.hidden = true;
  };
  $("#gCtxReply").onclick = () => {
    const m = S.msgs.find(mm => mm.id === ctx.dataset.mid);
    ctx.hidden = true;
    if (m && S.setReply) S.setReply(m);
  };
  $("#gCtxFwd").onclick = () => {
    const mid = ctx.dataset.mid;
    ctx.hidden = true;
    showForwardPicker([mid]);
  };
  $("#gCtxCopy").onclick = async () => {
    const m = S.msgs.find(mm => mm.id === ctx.dataset.mid);
    ctx.hidden = true;
    if (m && m.m && m.m.text) {
      try { await navigator.clipboard.writeText(m.m.text); toast("Copy ho gaya ✓"); } catch (e) { toast("Copy nahi hua"); }
    }
  };
  $("#gCtxSelect").onclick = () => {
    const mid = ctx.dataset.mid;
    ctx.hidden = true;
    S.selecting = true;
    S.selected = new Set([mid]);
    selRefresh();
  };
  $("#gCtxStar").onclick = () => {
    const mid = ctx.dataset.mid;
    ctx.hidden = true;
    toggleStar(mid);
  };
  $("#gCtxPin").onclick = () => {
    const mid = ctx.dataset.mid;
    ctx.hidden = true;
    const cref2 = doc(db, "chats", S.openChat.cid);
    if (S.chatLive && S.chatLive.pinnedMid === mid) updateDoc(cref2, { pinnedMid: deleteField() }).then(() => toast("Unpin ho gaya")).catch(() => toast("Pin nahi hua"));
    else updateDoc(cref2, { pinnedMid: mid }).then(() => toast("Message pin ho gaya 📌")).catch(() => toast("Pin nahi hua"));
  };

  $("#gCtxDelete").onclick = () => {
    const mid = ctx.dataset.mid, ts = +ctx.dataset.ts;
    const m = S.msgs.find(mm => mm.id === mid);
    ctx.hidden = true;
    if (!m) return;
    const card = $("#gInfoCard");
    const mine3 = m.from === S.user.uid;
    card.innerHTML = `<div class="ginfobody"><b>Delete message?</b>
      ${mine3 ? '<button class="gbtn" id="gDelEveryone" style="align-self:stretch">Delete for everyone</button>' : ""}
      <button class="gbtn" id="gDelMe" style="align-self:stretch">Delete for me</button>
      <button class="gbtn ghost" id="gDelCancel" style="align-self:stretch">Cancel</button></div>`;
    card.hidden = false;
    $("#gDelCancel").onclick = () => { card.hidden = true; };
    card.onclick = e => { if (e.target === card) card.hidden = true; };
    $("#gDelMe").onclick = () => {
      card.hidden = true;
      const k = "gchat_delme_" + S.openChat.cid;
      const arr = JSON.parse(localStorage.getItem(k) || "[]");
      if (!arr.includes(mid)) arr.push(mid);
      localStorage.setItem(k, JSON.stringify(arr));
      renderBubbles();
      toast("Message hataya (sirf tumhare liye)");
    };
    if (mine3) $("#gDelEveryone").onclick = () => { card.hidden = true; deleteMsg(mid, ts); };
  };
  $("#gCtxInfo").onclick = () => {
    const m = S.msgs.find(mm => mm.id === ctx.dataset.mid);
    ctx.hidden = true;
    if (m) showMsgInfo(m);
  };
  el.querySelectorAll(".gbubble[data-mid]").forEach(b => {
    const gi = b.querySelector(".gmsgimg");
    if (gi) gi.onclick = e => { if (S.selecting) return; e.stopPropagation(); openImgViewer(gi.src); };
    const au = b.querySelector(".gaudio");
    if (au) {
      const a = au.querySelector("audio"), sp = au.querySelector(".gspeed");
      if (a && sp) sp.onclick = e => {
        e.stopPropagation();
        const rates = [1, 1.5, 2];
        const i = (rates.indexOf(a.playbackRate) + 1) % rates.length;
        a.playbackRate = rates[i];
        sp.textContent = rates[i] + "x";
      };
    }
    const qq = b.querySelector(".gquote[data-qid]");
    if (qq) qq.onclick = e => {
      e.stopPropagation();
      const t = el.querySelector('.gbubble[data-mid="' + qq.dataset.qid + '"]');
      if (t) { t.scrollIntoView({ block: "center" }); t.classList.add("hlcur"); setTimeout(() => t.classList.remove("hlcur"), 1600); }
    };
    b.onclick = e => {
      if (!S.selecting) return;
      e.preventDefault();
      const id = b.dataset.mid;
      if (S.selected.has(id)) S.selected.delete(id); else S.selected.add(id);
      if (!S.selected.size) { exitSel(); return; }
      selRefresh();
    };
    b.oncontextmenu = e => { e.preventDefault(); if (S.selecting) return; openCtx(b, e.clientX, e.clientY); };
    let hold = null, swipe = null, moved = false;
    b.addEventListener("touchstart", e => { const t = e.touches[0]; moved = false; swipe = { x: t.clientX, y: t.clientY, dx: 0, active: false }; hold = setTimeout(() => openCtx(b, t.clientX, t.clientY), 600); }, { passive: true });
    b.addEventListener("dblclick", () => toggleReact(b.dataset.mid, "❤️"));
    let lastTap = 0;
    b.addEventListener("touchend", () => {
      clearTimeout(hold);
      const wasSwipe = swipe && swipe.active;
      if (wasSwipe && swipe.dx > 60) { const m = S.msgs.find(mm => mm.id === b.dataset.mid); if (m && !m.deleted && S.setReply) S.setReply(m); }
      b.style.transform = "";
      swipe = null;
      if (!wasSwipe && !moved) { const now = Date.now(); if (now - lastTap < 350) toggleReact(b.dataset.mid, "❤️"); lastTap = now; }
    });
    b.addEventListener("touchmove", e => {
      clearTimeout(hold);
      if (!swipe) return;
      const t = e.touches[0];
      const dx = t.clientX - swipe.x, dy = t.clientY - swipe.y;
      if (Math.abs(dx) > 8 || Math.abs(dy) > 8) moved = true;
      if (!swipe.active && dx > 14 && Math.abs(dx) > Math.abs(dy) * 1.5) swipe.active = true;
      if (swipe.active) { swipe.dx = Math.min(Math.max(dx, 0), 90); b.style.transform = `translateX(${swipe.dx}px)`; }
    }, { passive: true });
  });
  if (S.selecting) selRefresh();
}

async function showForwardPicker(mids) {
  const card = $("#gFwdCard");
  const list = [];
  for (const c of S.chats) {
    const uid2 = peerUidOf(c, S.user.uid);
    const p = await peerOf(uid2);
    list.push({ uid: uid2, name: uid2 === S.user.uid ? SELF_NAME : p.name || p.email || "Dost" });
  }
  const picked = new Set();
  card.innerHTML = `<div class="ginfobody"><b>Forward to…</b> <span id="gFwdCount" style="opacity:.6;font-size:12px"></span>
    ${list.length ? list.map(x => `<button class="gbtn gfwdrow" data-uid="${x.uid}">${esc(x.name)}</button>`).join("") : '<p>Koi aur chat nahi hai abhi</p>'}
    <button class="gbtn" id="gFwdSend" hidden>Send →</button>
    <button class="gbtn" id="gFwdClose">Cancel</button></div>`;
  card.hidden = false;
  const sendBtn = $("#gFwdSend");
  $("#gFwdClose").onclick = () => { card.hidden = true; };
  card.onclick = e => { if (e.target === card) card.hidden = true; };
  card.querySelectorAll(".gfwdrow").forEach(r => r.onclick = () => {
    const u = r.dataset.uid;
    if (picked.has(u)) { picked.delete(u); r.style.background = ""; r.style.fontWeight = ""; }
    else { picked.add(u); r.style.background = "rgba(37,211,102,.18)"; r.style.fontWeight = "700"; }
    sendBtn.hidden = picked.size === 0;
    $("#gFwdCount").textContent = picked.size ? `${picked.size} selected` : "";
  });
  sendBtn.onclick = async () => {
    card.hidden = true;
    const n = picked.size;
    for (const uid of picked) for (const mid of mids) await doForward(mid, uid, true);
    toast(n > 1 ? `${n} chats pe forward ho gaya ✓` : "Forward ho gaya ✓");
  };
}

function exitSel() {
  S.selecting = false;
  S.selected = new Set();
  renderChat();
  renderBubbles();
}

function selRefresh() {
  document.querySelectorAll(".gbubble[data-mid]").forEach(b => b.classList.toggle("seld", S.selecting && S.selected && S.selected.has(b.dataset.mid)));
  const head = document.querySelector(".gchatpage .ghead");
  if (!head || !S.selecting) return;
  const n = S.selected.size;
  const mineCount = [...S.selected].filter(id => { const m = S.msgs.find(mm => mm.id === id); return m && m.from === S.user.uid && !m.deleted; }).length;
  head.innerHTML = `<button class="gicon" id="gSelClose" aria-label="Close"><svg viewBox="0 0 24 24"><path d="M6 6l12 12M18 6L6 18"/></svg></button><b class="gtitle" style="flex:1">${n} selected</b>
    <button class="gicon" id="gSelStar" aria-label="Star"><svg viewBox="0 0 24 24" class="fill"><path d="M12 3l2.7 5.6 6.1.8-4.5 4.2 1.1 6L12 16.7 6.6 19.6l1.1-6L3.2 9.4l6.1-.8z"/></svg></button>
    <button class="gicon" id="gSelFwd" aria-label="Forward"><svg viewBox="0 0 24 24"><path d="M14 5l7 7-7 7v-4C8 15 5 17 3 20c0-6 4-10 11-10V5z"/></svg></button>
    ${mineCount ? `<button class="gicon" id="gSelDel" aria-label="Delete"><svg viewBox="0 0 24 24"><path d="M6 7h12M9 7V5h6v2m-8 0l1 12h8l1-12"/></svg></button>` : ""}`;
  $("#gSelClose").onclick = () => exitSel();
  $("#gSelStar").onclick = async () => {
    const cid = S.openChat.cid;
    for (const id of S.selected) { await updateDoc(doc(db, "chats", cid, "msgs", id), { ["stars." + S.user.uid]: true }).catch(() => {}); }
    toast("Star lag gayi ★");
    exitSel();
  };
  $("#gSelFwd").onclick = () => { const mids = [...S.selected]; exitSel(); showForwardPicker(mids); };
  const delBtn = $("#gSelDel");
  if (delBtn) delBtn.onclick = async () => {
    const cid = S.openChat.cid;
    const own = [...S.selected].filter(id => { const m = S.msgs.find(mm => mm.id === id); return m && m.from === S.user.uid && !m.deleted; });
    if (!confirm(`${own.length} message(s) delete kare sabke liye?`)) return;
    for (const id of own) { await updateDoc(doc(db, "chats", cid, "msgs", id), { deleted: true, iv: "", ct: "" }).catch(() => {}); }
    toast(own.length + " delete ho gaye");
    exitSel();
  };
}

async function deleteMsg(mid, ts) {
  if (!S.openChat) return;
  if (!confirm("Message delete karo sabke liye?")) return;
  const { cid, peerUid, peer } = S.openChat;
  await updateDoc(doc(db, "chats", cid, "msgs", mid), { deleted: true, iv: "", ct: "" });
  const chat = S.chats.find(c => chatIdFor(c.members[0], c.members[1]) === cid);
  if (chat && chat.lastAt && Math.abs(chat.lastAt.toMillis() - ts) < 5000 && peer.pubKey) {
    const key = await dmKey(S.priv, peer.pubKey, S.user.uid, peerUid);
    const { iv, ct } = await encMsg(key, { kind: "text", text: "🚫 Ye message delete kar diya gaya" });
    await updateDoc(doc(db, "chats", cid), { lastIv: iv, lastCt: ct });
  }
}

let vRec = null, vChunks = [], vStart = 0;
async function toggleVoice() {
  if (vRec && vRec.state === "recording") {
    vRec.stop();
    return;
  }
  if (!navigator.mediaDevices || !window.MediaRecorder) return toast("Is browser me voice message nahi chalega");
  try {
    const stream = await navigator.mediaDevices.getUserMedia({ audio: true });
    vChunks = [];
    vRec = new MediaRecorder(stream, { mimeType: MediaRecorder.isTypeSupported("audio/webm;codecs=opus") ? "audio/webm;codecs=opus" : undefined });
    vRec.ondataavailable = e => { if (e.data.size) vChunks.push(e.data); };
    vRec.onstop = async () => {
      stream.getTracks().forEach(t => t.stop());
      const dur = Math.round((Date.now() - vStart) / 1000);
      const blob = new Blob(vChunks, { type: vRec.mimeType || "audio/webm" });
      const btn = $("#gMic"); if (btn) btn.classList.remove("rec");
      if (dur < 1) return toast("Bahut chhota recording");
      if (blob.size > 500000) return toast("Voice message bahut lamba hai (45s tak)");
      const buf = await blob.arrayBuffer();
      await sendPayload({ kind: "audio", dataUrl: `data:${blob.type};base64,${b64(buf)}`, dur });
    };
    vStart = Date.now();
    vRec.start();
    const btn = $("#gMic"); if (btn) btn.classList.add("rec");
    toast("Recording… dobara dabao bhejne ke liye");
  } catch (e) { toast("Mic ki permission chahiye"); }
}

async function toggleReact(mid, emoji) {
  if (!S.openChat || !mid) return;
  const mref = doc(db, "chats", S.openChat.cid, "msgs", mid);
  const cur = S.msgs.find(m => m.id === mid);
  try {
    if (cur && cur.reactions && cur.reactions[S.user.uid] === emoji) {
      await updateDoc(mref, { ["reactions." + S.user.uid]: deleteField() });
    } else {
      await updateDoc(mref, { ["reactions." + S.user.uid]: emoji });
    }
  } catch (e) { /* ignore */ }
}

function showMsgInfo(x) {
  const card = $("#gInfoCard");
  if (!card || !S.openChat) return;
  const prm = (S.chatLive && S.chatLive.readBy && S.chatLive.readBy[S.openChat.peerUid] && S.chatLive.readBy[S.openChat.peerUid].toMillis()) || 0;
  const read = prm > 0 && x.ts <= prm;
  card.innerHTML = `<div class="ginfobody"><b>Message info</b>
    <p><span class="gticks">✓</span> Bheja: ${fmtTime(x.ts)}</p>
    <p>${read ? `<span class="gticks read">✓✓</span> Padha: ${fmtTime(prm)}` : '<span class="gticks">✓✓</span> Abhi nahi padha'}</p>
    <button class="gbtn" id="gInfoClose">OK</button></div>`;
  card.hidden = false;
  $("#gInfoClose").onclick = () => { card.hidden = true; };
  card.onclick = e => { if (e.target === card) card.hidden = true; };
}

async function toggleStar(mid) {
  if (!S.openChat || !mid) return;
  const mref = doc(db, "chats", S.openChat.cid, "msgs", mid);
  const m = S.msgs.find(mm => mm.id === mid);
  try {
    if (m && m.stars && m.stars[S.user.uid]) {
      await updateDoc(mref, { ["stars." + S.user.uid]: deleteField() });
    } else {
      await updateDoc(mref, { ["stars." + S.user.uid]: true });
    }
  } catch (e) { /* ignore */ }
}

async function renderStarred() {
  S.screen = "starred";
  root().innerHTML = `
  <div class="gpage">
    <header class="ghead"><button class="gicon" id="gBack" aria-label="Back"><svg viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></svg></button><b class="gtitle">Starred messages</b></header>
    <div class="gchatlist" id="gStarList"><div class="gempty"><p class="muted">Dhoondh rahe hain…</p></div></div>
  </div>`;
  $("#gBack").onclick = () => { S.screen = "home"; renderHome(); };
  const out = [];
  for (const c of S.chats) {
    const uid2 = peerUidOf(c, S.user.uid);
    const peer = await peerOf(uid2);
    if (!peer.pubKey) continue;
    const cid = chatIdFor(c.members[0], c.members[1]);
    const key = await dmKey(S.priv, peer.pubKey, S.user.uid, uid2);
    const snap = await getDocs(query(collection(db, "chats", cid, "msgs"), orderBy("ts", "desc"), limit(200)));
    for (const d of snap.docs) {
      const m = d.data();
      if (!m.stars || !m.stars[S.user.uid] || m.deleted) continue;
      const dec = await decMsg(key, m.iv, m.ct);
      out.push({ uid: uid2, name: peer.name || peer.email || "Dost", ts: m.ts ? m.ts.toMillis() : 0, dec });
    }
  }
  out.sort((a, b) => b.ts - a.ts);
  const list = $("#gStarList");
  if (!list) return;
  list.innerHTML = out.length ? out.map(x => `
    <button class="gchatrow" data-peer="${x.uid}">
      <span class="grow-main"><span class="grow-top"><b>${esc(x.name)}</b><span class="gtime">${fmtTime(x.ts)}</span></span>
      <span class="grow-sub"><span class="gprev">${x.dec ? (x.dec.kind === "text" ? esc(x.dec.text || "") : x.dec.kind === "image" ? "📷 " + esc(x.dec.caption || "Photo") : "🎤 Voice message") : "[decrypt nahi hua]"}</span></span></span>
    </button>`).join("") :
    `<div class="gempty"><p>Koi starred message nahi.</p><p class="muted">Kisi message pe long-press karke Star dabao.</p></div>`;
  list.querySelectorAll(".gchatrow").forEach(r => r.onclick = () => openChat(r.dataset.peer));
}

function openImgViewer(src) {
  const card = $("#gMediaView");
  if (!card) return;
  card.innerHTML = `<div class="gmediabig"><img id="gViewImg" src="${src}" alt="photo" draggable="false" /><span class="gbtnrow"><a class="gbtn" href="${src}" download="rahulshare-photo.jpg">⬇ Download</a><button class="gbtn" id="gMediaClose">Close</button></span></div>`;
  card.hidden = false;
  const img = $("#gViewImg");
  let scale = 1, tx = 0, ty = 0, drag = null;
  const apply = () => { img.style.transform = `translate(${tx}px,${ty}px) scale(${scale})`; img.style.cursor = scale > 1 ? "grab" : "zoom-in"; };
  img.ondblclick = () => { if (scale > 1) { scale = 1; tx = 0; ty = 0; } else scale = 2; apply(); };
  card.onwheel = e => { e.preventDefault(); scale = Math.min(5, Math.max(1, scale - Math.sign(e.deltaY) * 0.4)); if (scale === 1) { tx = 0; ty = 0; } apply(); };
  img.onmousedown = e => { if (scale > 1) { drag = { x: e.clientX - tx, y: e.clientY - ty }; img.style.cursor = "grabbing"; e.preventDefault(); } };
  window.onmousemove = e => { if (drag) { tx = e.clientX - drag.x; ty = e.clientY - drag.y; apply(); } };
  window.onmouseup = () => { if (drag) { drag = null; apply(); } };
  let lastTap2 = 0;
  img.addEventListener("touchend", () => { const now = Date.now(); if (now - lastTap2 < 350) { if (scale > 1) { scale = 1; tx = 0; ty = 0; } else scale = 2; apply(); } lastTap2 = now; });
  const close = () => { card.hidden = true; window.onmousemove = null; window.onmouseup = null; };
  $("#gMediaClose").onclick = close;
  card.onclick = e => { if (e.target === card) close(); };
  apply();
}

function exportChat() {
  if (!S.openChat) return;
  const p = S.openChat.peer;
  const lines = (S.msgs || []).map(x => {
    const who = x.from === S.user.uid ? (S.user.displayName || "Main") : (p.name || p.email || "Dost");
    const body = x.deleted ? "Ye message delete kar diya gaya" : x.m ? (x.m.kind === "text" ? (x.m.text || "") : x.m.kind === "image" ? (x.m.caption ? "[photo] " + x.m.caption : "[photo]") : "[voice message]") : "[decrypt nahi hua]";
    return `[${fmtTime(x.ts)}] ${who}: ${body}`;
  });
  const blob = new Blob([lines.join("\n")], { type: "text/plain" });
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = "RahulShare chat with " + (p.name || "dost").replace(/\W+/g, "_") + ".txt";
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 5000);
  toast("Chat export ho gaya ✓");
}

function renderPeerMedia() {
  if (!S.openChat) return;
  const photos = (S.msgs || []).filter(x => x.m && x.m.kind === "image");
  S.screen = "peermedia";
  root().innerHTML = `
  <div class="gpage">
    <header class="ghead"><button class="gicon" id="gBack" aria-label="Back"><svg viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></svg></button><b class="gtitle">Media</b></header>
    ${photos.length ? `<div class="gmediagrid">${photos.map(x => `<img class="gcell" data-mid="${x.id}" src="${esc(x.m.dataUrl)}" alt="photo" />`).join("")}</div>` : `<div class="gempty"><p>Koi photo nahi abhi tak.</p><p class="muted">Chat mein 📎 se photo bhejo.</p></div>`}
    <div class="ginfocard" id="gMediaView" hidden></div>
  </div>`;
  $("#gBack").onclick = () => renderPeerInfo();
  document.querySelectorAll(".gmediagrid .gcell").forEach(img => img.onclick = () => {
    const card = $("#gMediaView");
    card.innerHTML = `<div class="gmediabig"><img src="${img.src}" alt="photo" /><span class="gbtnrow"><a class="gbtn" id="gMediaDl" href="${img.src}" download="rahulshare-photo.jpg">⬇ Download</a><button class="gbtn" id="gMediaClose">Close</button></span></div>`;
    card.hidden = false;
    $("#gMediaClose").onclick = () => { card.hidden = true; };
    card.onclick = e => { if (e.target === card) card.hidden = true; };
  });
}

function renderPeerInfo() {
  if (!S.openChat) return;
  const oc = S.openChat;
  const p = Object.assign({}, oc.peer, S.peerLive || {});
  S.screen = "peerinfo";
  const media = (S.msgs || []).filter(x => x.m && x.m.kind === "image").length;
  const starred = (S.msgs || []).filter(x => x.stars && x.stars[S.user.uid]).length;
  const isBlocked = (S.blocked || []).includes(oc.peerUid);
  const nm = p.name || p.email || "Dost";
  const letter = (nm[0] || "?").toUpperCase();
  const av = p.photoURL ? `<img class="gprofilephoto" src="${esc(p.photoURL)}" alt="photo" />` : `<span class="gprofilephoto" style="background:#00a884;color:#fff;display:flex;align-items:center;justify-content:center;font-size:56px;font-weight:600">${esc(letter)}</span>`;
  root().innerHTML = `
  <div class="gpage">
    <header class="ghead"><button class="gicon" id="gBack" aria-label="Back"><svg viewBox="0 0 24 24"><path d="M15 5l-7 7 7 7"/></svg></button><b class="gtitle">Contact info</b></header>
    <div class="gprofile">
      ${av}
      <label>Name</label><p>${esc(nm)}</p>
      <label>About</label><p>${esc(p.about || "Hey there! Rahul Share pe hoon 👋")}</p>
      <label>Gmail</label><p>${esc(p.email || "")}</p>
    </div>
    <div class="gprofile gpeerrows">
      <button class="gpeerstat gpeerlink" id="gPiMedia">📷 Media: <b>${media}</b> photo${media === 1 ? "" : "s"} <span class="gpeerarrow">›</span></button>
      <p class="gpeerstat">★ Starred messages: <b>${starred}</b></p>
      <button class="gbtn" id="gPiBlock">${isBlocked ? "Unblock " : "Block "}${esc(nm)}</button>
    </div>
    <p class="muted gencp">🔒 Is chat ke messages end-to-end encrypted hain. Text, photos aur voice notes sirf tum dono ke devices pe khulte hain.</p>
  </div>`;
  $("#gBack").onclick = () => { openChat(oc.peerUid); };
  $("#gPiMedia").onclick = () => renderPeerMedia();
  $("#gPiBlock").onclick = async () => {
    const cur = new Set(S.blocked || []);
    if (cur.has(oc.peerUid)) cur.delete(oc.peerUid); else cur.add(oc.peerUid);
    S.blocked = [...cur];
    await updateDoc(doc(db, "users", S.user.uid), { blocked: S.blocked }).catch(() => {});
    toast(isBlocked ? "Unblock ho gaya ✓" : "Block ho gaya ✓");
    renderPeerInfo();
  };
}

async function doForward(mid, targetUid, silent) {
  const m = S.msgs.find(mm => mm.id === mid);
  if (!m || !m.m) return;
  const cid = chatIdFor(S.user.uid, targetUid);
  const cref = doc(db, "chats", cid);
  let csnap = null;
  try { csnap = await getDoc(cref); } catch (e) { csnap = null; }
  if (!csnap || !csnap.exists()) {
    await setDoc(cref, { members: [S.user.uid, targetUid].sort(), createdAt: serverTimestamp(), lastAt: null, lastFrom: null, lastIv: null, lastCt: null });
  }
  const peer = await peerOf(targetUid);
  if (!peer.pubKey) return toast("Is user ne abhi tak app nahi khola, key nahi mili");
  const obj = { kind: m.m.kind, fwd: true };
  if (m.m.kind === "text") obj.text = m.m.text;
  else if (m.m.kind === "image") { obj.dataUrl = m.m.dataUrl; if (m.m.caption) obj.caption = m.m.caption; }
  else if (m.m.kind === "audio") { obj.dataUrl = m.m.dataUrl; obj.dur = m.m.dur; }
  const key = await dmKey(S.priv, peer.pubKey, S.user.uid, targetUid);
  const { iv, ct } = await encMsg(key, obj);
  await addDoc(collection(db, "chats", cid, "msgs"), { from: S.user.uid, iv, ct, ts: serverTimestamp() });
  await updateDoc(cref, { lastAt: serverTimestamp(), lastFrom: S.user.uid, lastIv: iv, lastCt: ct });
  if (!silent) toast("Forward ho gaya ✓");
}

async function sendText() {
  const inp = $("#gInput");
  const text = inp.value.trim();
  if (!text || !S.openChat) return;
  inp.value = "";
  inp.dispatchEvent(new Event("input"));
  await sendPayload({ kind: "text", text });
}

async function previewImage(file) {
  if (!S.openChat) return;
  toast("Photo taiyar ho rahi hai…");
  const img = await createImageBitmap(file);
  const max = 1024;
  const scale = Math.min(1, max / Math.max(img.width, img.height));
  const cv = document.createElement("canvas");
  cv.width = Math.round(img.width * scale); cv.height = Math.round(img.height * scale);
  cv.getContext("2d").drawImage(img, 0, 0, cv.width, cv.height);
  const dataUrl = cv.toDataURL("image/jpeg", 0.82);
  if (dataUrl.length > 700000) return toast("Photo bahut badi hai, chhoti photo bhejo");
  const card = $("#gCapCard");
  card.innerHTML = `<div class="ginfobody gcapbody"><img class="gcapprev" src="${dataUrl}" alt="preview" />
    <input id="gCapInput" placeholder="Caption likho (optional)…" autocomplete="off" maxlength="300" />
    <span class="gbtnrow"><button class="gbtn ghost" id="gCapCancel">Cancel</button><button class="gbtn" id="gCapSend">Bhejo ➤</button></span></div>`;
  card.hidden = false;
  $("#gCapInput").focus();
  $("#gCapCancel").onclick = () => { card.hidden = true; };
  card.onclick = e => { if (e.target === card) card.hidden = true; };
  const doSend = async () => {
    const caption = $("#gCapInput").value.trim().slice(0, 300);
    card.hidden = true;
    toast("Photo bhej rahe hain…");
    const obj = { kind: "image", dataUrl };
    if (caption) obj.caption = caption;
    await sendPayload(obj);
  };
  $("#gCapSend").onclick = doSend;
  $("#gCapInput").addEventListener("keydown", e => { if (e.key === "Enter") { e.preventDefault(); doSend(); } });
}

async function sendPayload(obj) {
  const { cid, peerUid, peer } = S.openChat;
  if (S.reply) { obj.r = { n: S.reply.name, t: S.reply.t, id: S.reply.id }; if (S.clearReply) S.clearReply(); }
  if (!peer.pubKey) return toast("Is user ne abhi tak app nahi khola, key nahi mili");
  const key = await dmKey(S.priv, peer.pubKey, S.user.uid, peerUid);
  const { iv, ct } = await encMsg(key, obj);
  S.forceScroll = true;
  await addDoc(collection(db, "chats", cid, "msgs"), { from: S.user.uid, iv, ct, ts: serverTimestamp() });
  await updateDoc(doc(db, "chats", cid), { lastAt: serverTimestamp(), lastFrom: S.user.uid, lastIv: iv, lastCt: ct });
}

async function refreshUnread() {
  S.unread = S.unread || {};
  for (const c of S.chats) {
    const cid = chatIdFor(c.members[0], c.members[1]);
    const lastMs = c.lastAt ? c.lastAt.toMillis() : 0;
    const rt = readTs(cid);
    if (!lastMs || lastMs <= rt || c.lastFrom === S.user.uid) { S.unread[cid] = 0; continue; }
    S._unreadSrc = S._unreadSrc || {};
    if (S._unreadSrc[cid] === lastMs && S.unread[cid] != null) continue;
    try {
      const q2 = query(collection(db, "chats", cid, "msgs"), where("ts", ">", new Date(rt || 0)));
      const n = await getCountFromServer(q2);
      S.unread[cid] = n.data().count;
      S._unreadSrc[cid] = lastMs;
    } catch (e) { S.unread[cid] = 1; }
  }
}

async function resetDeviceKey() {
  if (!confirm("Is device ko main device banana hai? Iske baad naye messages isi device ki key se encrypt honge. Jo messages purani key se encrypt hue the, wo is device pe nahi khulenge.")) return;
  await setDoc(doc(db, "users", S.user.uid), { pubKey: S.myPub, updatedAt: serverTimestamp() }, { merge: true });
  S.foreignKey = false;
  localStorage.removeItem("gchat_force_foreign");
  toast("Ho gaya — ab se naye messages is device pe khulenge");
  renderHome();
}

/* ---------- auth + boot ---------- */
async function afterSignIn(result) {
  if (result) {
    const cred = GoogleAuthProvider.credentialFromResult(result);
    if (cred && cred.accessToken) { S.accessToken = cred.accessToken; sessionStorage.setItem("gchat_token", cred.accessToken); }
  }
  S.user = auth.currentUser;
  if (!S.user) return;
  const { priv, jwkPub } = await loadOrCreateKeys();
  S.priv = priv; S.myPub = jwkPub;
  const udocPre = await getDoc(doc(db, "users", S.user.uid));
  const existingPub = udocPre.exists() ? udocPre.data().pubKey : null;
  const profile = {
    name: S.user.displayName || "", email: (S.user.email || "").toLowerCase(),
    photoURL: S.user.photoURL || "", updatedAt: serverTimestamp()
  };
  if (!existingPub) profile.pubKey = jwkPub;
  else S.foreignKey = !["kty", "crv", "x", "y"].every(k => existingPub[k] === jwkPub[k]);
  await setDoc(doc(db, "users", S.user.uid), profile, { merge: true });
  const prof = { name: profile.name, email: profile.email, photoURL: profile.photoURL, pubKey: existingPub || jwkPub, updatedAt: serverTimestamp() };
  if (udocPre.exists() && udocPre.data().about) prof.about = udocPre.data().about;
  setDoc(doc(db, "profiles", S.user.uid), prof, { merge: true }).catch(() => {});
  if (profile.email) sha256hex(profile.email).then(h => setDoc(doc(db, "directory", h), { uid: S.user.uid, updatedAt: serverTimestamp() }, { merge: true })).catch(() => {});
  const udoc = udocPre;
  S.about = (udoc.exists() && udoc.data().about) || "";
  S.blocked = (udoc.exists() && udoc.data().blocked) || [];
  S.pinned = (udoc.exists() && udoc.data().pinned) || [];
  S.archived = (udoc.exists() && udoc.data().archived) || [];
  S.hidden = (udoc.exists() && udoc.data().hidden) || {};
  const beat = () => { updateDoc(doc(db, "users", S.user.uid), { lastActive: serverTimestamp() }).catch(() => {}); updateDoc(doc(db, "profiles", S.user.uid), { lastActive: serverTimestamp() }).catch(() => {}); };
  beat();
  clearInterval(S.beatTimer);
  S.beatTimer = setInterval(() => { if (!document.hidden) beat(); }, 25000);
  if (!S.visHooked) { S.visHooked = true; document.addEventListener("visibilitychange", () => { if (!document.hidden && S.user) beat(); }); }
  showGApp();
  if (S.unsubChats) S.unsubChats();
  const cq = query(collection(db, "chats"), where("members", "array-contains", S.user.uid));
  S.unsubChats = onSnapshot(cq, async snap => {
    S.chats = snap.docs.map(d => d.data());
    await refreshUnread();
    if (S.screen === "home") renderHome();
  });
  renderHome();
}

function showGApp() {
  $("#lobby").hidden = true;
  $("#room").hidden = true;
  root().hidden = false;
  document.body.classList.add("gmode");
}
function hideGApp() {
  root().hidden = true;
  document.body.classList.remove("gmode");
  $("#lobby").hidden = false;
}

async function googleSignIn() {
  try {
    const result = await signInWithPopup(auth, provider);
    await afterSignIn(result);
  } catch (e) {
    if (e && e.code === "auth/unauthorized-domain") toast("Domain authorize nahi hai");
    else if (e && e.code !== "auth/popup-closed-by-user") toast("Sign-in nahi hua: " + (e.code || e.message));
  }
}

onAuthStateChanged(auth, u => {
  if (u) { S.accessToken = S.accessToken || sessionStorage.getItem("gchat_token"); afterSignIn(null); }
  else { S.user = null; hideGApp(); }
});

const btn = $("#googleBtn");
if (btn) btn.addEventListener("click", googleSignIn);
