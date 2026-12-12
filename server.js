const express = require("express");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");
const {
  S3Client, PutObjectCommand, GetObjectCommand, HeadObjectCommand, DeleteObjectCommand,
} = require("@aws-sdk/client-s3");
const { getSignedUrl } = require("@aws-sdk/s3-request-presigner");

const app = express();
app.set("trust proxy", 1);
const PORT = process.env.PORT || 3000;
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || "";
const ADMIN_EMAIL = (process.env.ADMIN_EMAIL || "").trim().toLowerCase();
const SESSION_SECRET = process.env.SESSION_SECRET || ADMIN_PASSWORD;
const SLOTS = 24;
const SESSION_MS = 12 * 60 * 60 * 1000;
const MAX_AUDIO = 60 * 1024 * 1024;
const RADIO_TZ = process.env.RADIO_TZ || "America/Port-au-Prince";
const MAX_COVER = 5 * 1024 * 1024;

// ---------- storage: Cloudflare R2 when configured, local disk otherwise ----------
const R2 = {
  endpoint: process.env.R2_ENDPOINT,
  key: process.env.R2_ACCESS_KEY_ID,
  secret: process.env.R2_SECRET_ACCESS_KEY,
  bucket: process.env.R2_BUCKET_NAME,
  region: process.env.R2_REGION || "auto",
  publicUrl: (process.env.R2_PUBLIC_URL || "").replace(/\/+$/, ""),
};
const useR2 = !!(R2.endpoint && R2.key && R2.secret && R2.bucket && R2.publicUrl);
const s3 = useR2
  ? new S3Client({
      region: R2.region,
      endpoint: R2.endpoint,
      forcePathStyle: true,
      credentials: { accessKeyId: R2.key, secretAccessKey: R2.secret },
      maxAttempts: 5,
    })
  : null;

const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, "data");
// R2 sometimes answers with a transient Cloudflare error: retry before giving up.
const isMissing = (e) => e && (e.name === "NoSuchKey" || e.name === "NotFound" || (e.$metadata && e.$metadata.httpStatusCode === 404));
async function retry(fn, tries = 4) {
  for (let i = 1; ; i++) {
    try { return await fn(); } catch (e) {
      if (i >= tries || isMissing(e)) throw e;
      await new Promise((r) => setTimeout(r, 400 * i));
    }
  }
}

const UPLOAD_DIR = path.join(DATA_DIR, "uploads");
if (!useR2) fs.mkdirSync(UPLOAD_DIR, { recursive: true });

const KEY_RE = /^(audio|cover|sample)\/[a-f0-9]{24}\.(mp3|m4a|aac|wav|ogg|flac|jpg|png|webp)$/;
const localPath = (key) => path.join(UPLOAD_DIR, key.replace("/", "_"));

const storage = {
  url: (key) => (useR2 ? `${R2.publicUrl}/${key}` : `/media/${key.replace("/", "_")}`),
  async presignPut(key, contentType, size) {
    if (!useR2) return `/api/admin/local-upload/${key}`;
    return getSignedUrl(
      s3,
      new PutObjectCommand({ Bucket: R2.bucket, Key: key, ContentType: contentType, ContentLength: size }),
      { expiresIn: 3600, unhoistableHeaders: new Set(["content-length"]) }
    );
  },
  async size(key) {
    try {
      if (!useR2) return fs.statSync(localPath(key)).size;
      return (await retry(() => s3.send(new HeadObjectCommand({ Bucket: R2.bucket, Key: key })))).ContentLength;
    } catch (e) {
      if (!useR2 || isMissing(e)) return null;
      throw e; // a storage outage is not "file missing"
    }
  },
  async remove(key) {
    if (!key) return;
    try {
      if (!useR2) fs.unlinkSync(localPath(key));
      else await s3.send(new DeleteObjectCommand({ Bucket: R2.bucket, Key: key }));
    } catch {}
  },
};

// ---------- tiny JSON store (db.json lives in the same storage, so it survives deploys) ----------
let dbCache = null;
let writeChain = Promise.resolve();
// A show runs SHOW_SEC and then the stream moves on to the next show; inside it the tracks play in random order.
const SHOW_SEC = Number(process.env.SHOW_SEC) || 3600; // env override is for tests
// Older shows had a single `audio`: turn it into a one-track list.
function migrateShows(db) {
  db.shows = db.shows || {};
  for (const s of Object.values(db.shows)) {
    if (!s.tracks) {
      s.tracks = s.audio ? [{ id: crypto.randomBytes(6).toString("hex"), audio: s.audio, audioName: s.audioName || "", durationSec: s.durationSec || 0 }] : [];
    }
    delete s.audio; delete s.audioName; delete s.durationSec;
  }
  return db;
}
// Random order, every track once before any repeats, long enough to fill the whole show. Stored in `live`, so every listener hears the same order.
function buildQueue(show, lastId) {
  const tr = ((show && show.tracks) || []).filter((t) => t.durationSec > 0);
  if (!tr.length) return [];
  const q = [];
  let total = 0, last = lastId || null;
  while (total < SHOW_SEC + 60 && q.length < 600) {
    const bag = tr.slice();
    for (let i = bag.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [bag[i], bag[j]] = [bag[j], bag[i]]; }
    if (bag.length > 1 && bag[0].id === last) bag.push(bag.shift());
    for (const t of bag) { q.push(t.id); total += t.durationSec; last = t.id; if (total >= SHOW_SEC + 60) break; }
  }
  return q;
}

async function loadDb() {
  if (dbCache) return dbCache;
  let raw = null;
  try {
    if (useR2) {
      const r = await retry(() => s3.send(new GetObjectCommand({ Bucket: R2.bucket, Key: "db.json" })));
      raw = await r.Body.transformToString();
    } else {
      raw = fs.readFileSync(path.join(DATA_DIR, "db.json"), "utf8");
    }
  } catch (e) {
    // only a missing db.json means "empty"; any other error must not be saved over the real data
    if (useR2 && !isMissing(e)) throw e;
  }
  try {
    dbCache = migrateShows(raw ? JSON.parse(raw) : { shows: {}, samples: [], live: null });
  } catch {
    dbCache = { shows: {}, samples: [], live: null };
  }
  return dbCache;
}
function saveDb(db) {
  const body = JSON.stringify(db, null, 2);
  const run = async () => {
    if (useR2) {
      await retry(() => s3.send(new PutObjectCommand({ Bucket: R2.bucket, Key: "db.json", Body: body, ContentType: "application/json" })));
    } else {
      const f = path.join(DATA_DIR, "db.json");
      fs.writeFileSync(f + ".tmp", body);
      fs.renameSync(f + ".tmp", f);
    }
  };
  const p = writeChain.then(run);
  writeChain = p.catch(() => {}); // one failed save must not poison every later one
  return p;
}
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res, next)).catch(next);

// ---------- admin session (signed cookie) ----------
const sha = (s) => crypto.createHash("sha256").update(String(s)).digest();
const same = (a, b) => crypto.timingSafeEqual(sha(a), sha(b));
const sign = (v) => crypto.createHmac("sha256", SESSION_SECRET).update(v).digest("hex");

function parseCookies(req) {
  const out = {};
  (req.headers.cookie || "").split(";").forEach((p) => {
    const i = p.indexOf("=");
    if (i > 0) out[p.slice(0, i).trim()] = decodeURIComponent(p.slice(i + 1).trim());
  });
  return out;
}
function isAdmin(req) {
  if (!SESSION_SECRET) return false;
  const [exp, sig] = (parseCookies(req).envox_admin || "").split(".");
  if (!exp || !sig || Number(exp) < Date.now()) return false;
  const good = sign(exp);
  return sig.length === good.length && crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(good));
}
function requireAdmin(req, res, next) {
  if (isAdmin(req)) return next();
  res.status(401).json({ error: "Ou pa konekte." });
}

// brute-force guard: 5 failed attempts per IP per 15 min
const fails = new Map();
const tooManyFails = (ip) => { const f = fails.get(ip); return f && f.until > Date.now() && f.n >= 5; };
function noteFail(ip) {
  const f = fails.get(ip);
  if (!f || f.until < Date.now()) fails.set(ip, { n: 1, until: Date.now() + 15 * 60 * 1000 });
  else f.n++;
}

// ---------- API ----------
const withUrls = (s) => ({
  title: s.title, host: s.host, cover: s.cover, updatedAt: s.updatedAt,
  coverUrl: s.cover ? storage.url(s.cover) : null,
  tracks: (s.tracks || []).map((t) => ({ id: t.id, name: t.audioName, durationSec: t.durationSec, audioUrl: storage.url(t.audio) })),
});

app.get("/api/shows", wrap(async (req, res) => {
  const db = await loadDb();
  const shows = [];
  for (let i = 0; i < SLOTS; i++) shows.push(db.shows[i] ? { slot: i, ...withUrls(db.shows[i]) } : { slot: i, empty: true });
  res.json({ shows });
}));

// Public: everything the player needs. currentSlot is the hour in RADIO_TZ so every listener starts on the same show.
app.get("/api/playlist", wrap(async (req, res) => {
  const db = await loadDb();
  const shows = [];
  for (let i = 0; i < SLOTS; i++) if (db.shows[i]) shows.push({ slot: i, ...withUrls(db.shows[i]) });
  const samples = db.samples.map((s) => ({ id: s.id, name: s.name, durationSec: s.durationSec || 0, audioUrl: storage.url(s.audio) }));
  const hour = Number(new Intl.DateTimeFormat("en-GB", { hour: "2-digit", hour12: false, timeZone: RADIO_TZ }).format(new Date())) % 24;
  res.json({ shows, samples, showSec: SHOW_SEC, currentSlot: hour, live: db.live || null, now: Date.now(),
    pads: padList(db).map((p) => p && { name: p.name, durationSec: p.durationSec, audioUrl: storage.url(p.audio) }),
    padEvent: db.padEvent || null });
}));

app.get("/api/admin/me", (req, res) =>
  res.json({ admin: isAdmin(req), configured: !!ADMIN_PASSWORD, emailRequired: !!ADMIN_EMAIL, storage: useR2 ? "r2" : "local" }));

app.post("/api/admin/login", express.json(), (req, res) => {
  if (!ADMIN_PASSWORD) return res.status(503).json({ error: "ADMIN_PASSWORD pa defini sou sèvè a." });
  if (tooManyFails(req.ip)) return res.status(429).json({ error: "Twòp esè. Eseye ankò nan 15 minit." });
  const body = req.body || {};
  const emailOk = !ADMIN_EMAIL || same(String(body.email || "").trim().toLowerCase(), ADMIN_EMAIL);
  const passOk = same(body.password || "", ADMIN_PASSWORD);
  if (!(emailOk && passOk)) {
    noteFail(req.ip);
    return res.status(401).json({ error: ADMIN_EMAIL ? "Imèl oswa modpas la pa bon." : "Modpas la pa bon." });
  }
  fails.delete(req.ip);
  const exp = String(Date.now() + SESSION_MS);
  const secure = req.protocol === "https" ? "; Secure" : "";
  res.setHeader("Set-Cookie", `envox_admin=${exp}.${sign(exp)}; HttpOnly; SameSite=Strict; Path=/; Max-Age=${SESSION_MS / 1000}${secure}`);
  res.json({ ok: true });
});

app.post("/api/admin/logout", (req, res) => {
  res.setHeader("Set-Cookie", "envox_admin=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0");
  res.json({ ok: true });
});

// Step 1 of an upload: the server picks the key and returns where to PUT the file.
const AUDIO_TYPES = {
  "audio/mpeg": "mp3", "audio/mp3": "mp3", "audio/mp4": "m4a", "audio/x-m4a": "m4a", "audio/m4a": "m4a",
  "audio/aac": "aac", "audio/x-aac": "aac", "audio/wav": "wav", "audio/x-wav": "wav", "audio/wave": "wav",
  "audio/ogg": "ogg", "audio/flac": "flac", "audio/x-flac": "flac",
};
const KINDS = {
  audio: { types: AUDIO_TYPES, max: MAX_AUDIO, prefix: "audio" },
  sample: { types: AUDIO_TYPES, max: MAX_AUDIO, prefix: "sample" },
  cover: { types: { "image/jpeg": "jpg", "image/png": "png", "image/webp": "webp" }, max: MAX_COVER, prefix: "cover" },
};
app.post("/api/admin/upload-url", requireAdmin, express.json(), wrap(async (req, res) => {
  const { kind, contentType, size } = req.body || {};
  const k = KINDS[kind];
  if (!k) return res.status(400).json({ error: "Tip fichye pa valid." });
  const ext = k.types[contentType];
  if (!ext) return res.status(400).json({ error: kind === "cover" ? "Cover a dwe yon imaj JPG, PNG oswa WEBP." : "Fichye a dwe yon audio (MP3, M4A, AAC, WAV, OGG oswa FLAC)." });
  if (!Number.isInteger(size) || size <= 0 || size > k.max) {
    return res.status(400).json({ error: `Fichye a twò gwo (maks ${Math.round(k.max / 1048576)} MB).` });
  }
  const key = `${k.prefix}/${crypto.randomBytes(12).toString("hex")}.${ext}`;
  res.json({ key, uploadUrl: await storage.presignPut(key, contentType, size) });
}));

// Local-disk fallback target for step 1 (used only when R2 is not configured).
app.put("/api/admin/local-upload/:kind/:file", requireAdmin, (req, res, next) => {
  const key = `${req.params.kind}/${req.params.file}`;
  if (useR2 || !KEY_RE.test(key)) return res.status(400).json({ error: "Kle pa valid." });
  const max = key.startsWith("cover/") ? MAX_COVER : MAX_AUDIO;
  let n = 0;
  const out = fs.createWriteStream(localPath(key));
  req.on("data", (c) => { n += c.length; if (n > max) { req.destroy(); out.destroy(); fs.unlink(localPath(key), () => {}); } });
  req.pipe(out);
  out.on("finish", () => res.json({ ok: true }));
  out.on("error", next);
});

async function checkKey(key, kind) {
  if (!KEY_RE.test(key || "") || !key.startsWith(KINDS[kind].prefix + "/")) return "Kle fichye a pa valid.";
  if ((await storage.size(key)) === null) return "Fichye a pa jwenn nan estokaj la. Voye l ankò.";
  return null;
}

app.put("/api/admin/shows/:slot", requireAdmin, express.json({ limit: "1mb" }), wrap(async (req, res) => {
  const slot = Number(req.params.slot);
  if (!Number.isInteger(slot) || slot < 0 || slot >= SLOTS) return res.status(400).json({ error: "Slot pa valid." });
  const db = await loadDb();
  const old = db.shows[slot];
  const b = req.body || {};
  const title = String(b.title || "").trim().slice(0, 100);
  if (!title) return res.status(400).json({ error: "Tit emisyon an obligatwa." });
  // new music for this show (appended to the list); one `audioKey` is still accepted
  const items = Array.isArray(b.tracks) ? b.tracks : b.audioKey ? [{ audioKey: b.audioKey, audioName: b.audioName, durationSec: b.durationSec }] : [];
  if (!old && !items.length) return res.status(400).json({ error: "Ajoute omwen yon mizik." });
  if ((old ? old.tracks.length : 0) + items.length > 100) return res.status(400).json({ error: "Maksimòm 100 mizik pou chak emisyon." });
  const added = [];
  for (const it of items) {
    const e = await checkKey(it && it.audioKey, "audio");
    if (e) return res.status(400).json({ error: e });
    const dur = Number(it.durationSec);
    if (!(dur > 0)) return res.status(400).json({ error: "Mwen pa ka li dire mizik la: " + String(it.audioName || "").slice(0, 80) });
    added.push({ id: crypto.randomBytes(6).toString("hex"), audio: it.audioKey, audioName: String(it.audioName || "").slice(0, 200), durationSec: dur });
  }
  if (b.coverKey) { const e = await checkKey(b.coverKey, "cover"); if (e) return res.status(400).json({ error: e }); }
  const show = {
    title,
    host: String(b.host || "").trim().slice(0, 100),
    tracks: [...(old ? old.tracks : []), ...added],
    cover: b.coverKey || (old && old.cover) || null,
    updatedAt: new Date().toISOString(),
  };
  db.shows[slot] = show;
  await saveDb(db);
  if (old && b.coverKey) await storage.remove(old.cover);
  res.json({ slot, ...withUrls(show) });
}));

app.delete("/api/admin/shows/:slot/tracks/:id", requireAdmin, wrap(async (req, res) => {
  const slot = Number(req.params.slot);
  const db = await loadDb();
  const show = db.shows[slot];
  const t = show && show.tracks.find((x) => x.id === req.params.id);
  if (!t) return res.status(404).json({ error: "Mizik sa a pa egziste." });
  if (show.tracks.length < 2) return res.status(400).json({ error: "Emisyon an dwe gen omwen yon mizik. Efase emisyon an si w vle retire l." });
  show.tracks = show.tracks.filter((x) => x.id !== t.id);
  await saveDb(db);
  await storage.remove(t.audio);
  res.json({ ok: true });
}));

// Next show after `slot` (hourly order, wrapping), and a random sample that differs from the previous one.
function planNext(db, slot, prevSampleId) {
  let next = slot;
  for (let step = 1; step <= 24; step++) { const c = (slot + step) % 24; if (db.shows[c]) { next = c; break; } }
  const pool = db.samples.length > 1 ? db.samples.filter((x) => x.id !== prevSampleId) : db.samples;
  const sample = pool.length ? pool[Math.floor(Math.random() * pool.length)] : null;
  return { slot: next, sampleId: sample ? sample.id : null, queue: buildQueue(db.shows[next]) };
}
// Admin picks the live show. Every call bumps `seq`, so listeners hear a sample and then the show again.
app.post("/api/admin/live", requireAdmin, express.json(), wrap(async (req, res) => {
  const slot = Number(req.body && req.body.slot);
  const db = await loadDb();
  if (!Number.isInteger(slot) || !db.shows[slot]) return res.status(400).json({ error: "Emisyon sa a pa egziste." });
  // The sample is picked here so every listener hears the same one at the same moment.
  const pool = db.samples.length > 1 ? db.samples.filter((x) => x.id !== (db.live && db.live.sampleId)) : db.samples;
  const sample = pool.length ? pool[Math.floor(Math.random() * pool.length)] : null;
  db.live = { slot, seq: ((db.live && db.live.seq) || 0) + 1, at: Date.now(), sampleId: sample ? sample.id : null, queue: buildQueue(db.shows[slot]), next: planNext(db, slot, sample ? sample.id : null) };
  await saveDb(db);
  res.json(db.live);
}));

app.delete("/api/admin/live", requireAdmin, wrap(async (req, res) => {
  const db = await loadDb();
  db.live = db.live ? { slot: null, seq: db.live.seq, at: Date.now() } : null;
  await saveDb(db);
  res.json({ ok: true });
}));

app.delete("/api/admin/shows/:slot", requireAdmin, wrap(async (req, res) => {
  const slot = Number(req.params.slot);
  const db = await loadDb();
  const old = db.shows[slot];
  if (old) {
    delete db.shows[slot];
    if (db.live && db.live.slot === slot) db.live = { slot: null, seq: db.live.seq, at: Date.now() };
    await saveDb(db);
    for (const t of old.tracks) await storage.remove(t.audio);
    await storage.remove(old.cover);
  }
  res.json({ ok: true });
}));

// ---------- PAD: 6 spot buttons (audio < 8 s) played over the running show ----------
const PADS = 6, MAX_PAD_SEC = 8;
function padList(db) { return Array.from({ length: PADS }, (_, i) => (db.pads && db.pads[i]) || null); }
function padIndex(req) { const n = Number(req.params.n); return Number.isInteger(n) && n >= 0 && n < PADS ? n : -1; }

app.get("/api/admin/pads", requireAdmin, wrap(async (req, res) => {
  res.json({ pads: padList(await loadDb()).map((p) => p && { ...p, audioUrl: storage.url(p.audio) }) });
}));

app.put("/api/admin/pads/:n", requireAdmin, express.json(), wrap(async (req, res) => {
  const n = padIndex(req);
  if (n < 0) return res.status(400).json({ error: "Bouton sa a pa egziste." });
  const b = req.body || {};
  const e = await checkKey(b.audioKey, "sample");
  if (e) return res.status(400).json({ error: e });
  const dur = Number(b.durationSec);
  if (!(dur > 0 && dur < MAX_PAD_SEC)) return res.status(400).json({ error: "Spot la dwe dire mwens ke 8 segond." });
  const db = await loadDb();
  db.pads = padList(db);
  const old = db.pads[n];
  db.pads[n] = {
    name: String(b.name || "").trim().slice(0, 40) || `Spot ${n + 1}`,
    audio: b.audioKey,
    durationSec: dur,
    everyMin: (old && old.everyMin) || 0,
  };
  await saveDb(db);
  if (old && old.audio !== b.audioKey) await storage.remove(old.audio);
  res.json({ ...db.pads[n], audioUrl: storage.url(b.audioKey) });
}));

app.delete("/api/admin/pads/:n", requireAdmin, wrap(async (req, res) => {
  const n = padIndex(req);
  if (n < 0) return res.status(400).json({ error: "Bouton sa a pa egziste." });
  const db = await loadDb();
  db.pads = padList(db);
  const old = db.pads[n];
  db.pads[n] = null;
  await saveDb(db);
  if (old) await storage.remove(old.audio);
  res.json({ ok: true });
}));

// Pads 4-6 (index 3..5) are scheduled: they fire by themselves every `everyMin` minutes while a live show is running.
const FIRST_SCHEDULED_PAD = 3;
app.patch("/api/admin/pads/:n/schedule", requireAdmin, express.json(), wrap(async (req, res) => {
  const n = padIndex(req);
  if (n < FIRST_SCHEDULED_PAD) return res.status(400).json({ error: "Se pad 4, 5 ak 6 ki ka pwograme." });
  const every = Math.round(Number(req.body && req.body.everyMin));
  if (!Number.isFinite(every) || every < 0 || every > 1440) return res.status(400).json({ error: "Minit yo dwe ant 0 ak 1440 (0 = pa pwograme)." });
  const db = await loadDb();
  db.pads = padList(db);
  if (!db.pads[n]) return res.status(400).json({ error: "Mete yon spot nan pad sa a anvan." });
  db.pads[n].everyMin = every;
  await saveDb(db);
  padLast[n] = Date.now(); // the countdown restarts from now
  res.json({ n, everyMin: every });
}));
// When the live show ends, the stream moves on by itself: next show, preceded by a random sample.
setInterval(async () => {
  try {
    const db = await loadDb();
    let live = db.live, changed = false;
    for (let guard = 0; guard < 30 && live && live.slot !== null; guard++) {
      const show = db.shows[live.slot];
      if (!show) break;
      const sample = db.samples.find((x) => x.id === live.sampleId);
      const endAt = live.at + (((sample && sample.durationSec) || 0) + SHOW_SEC) * 1000;
      if (Date.now() < endAt) break;
      let nx = live.next;
      if (!nx || !db.shows[nx.slot]) nx = planNext(db, live.slot, live.sampleId);
      if (nx.sampleId && !db.samples.find((x) => x.id === nx.sampleId)) nx = { slot: nx.slot, sampleId: null };
      const queue = nx.queue && nx.queue.length ? nx.queue : buildQueue(db.shows[nx.slot]);
      live = { slot: nx.slot, seq: live.seq + 1, at: endAt, sampleId: nx.sampleId, queue, next: planNext(db, nx.slot, nx.sampleId) };
      changed = true;
    }
    if (changed) { db.live = live; await saveDb(db); }
  } catch (e) { console.error("live advance:", e.message); }
}, 1000);
const padLast = {};
let padTickBusy = false;
setInterval(async () => {
  if (padTickBusy) return;
  padTickBusy = true;
  try {
    const db = await loadDb();
    const live = db.live, show = live && live.slot !== null && db.shows[live.slot];
    if (!show) return;
    const sample = db.samples.find((x) => x.id === live.sampleId);
    const total = ((sample && sample.durationSec) || 0) + SHOW_SEC;
    if ((Date.now() - live.at) / 1000 > total + 2) return; // live show already over
    const now = Date.now();
    const pads = padList(db);
    for (let n = FIRST_SCHEDULED_PAD; n < PADS; n++) {
      const p = pads[n];
      if (!p || !(p.everyMin > 0)) continue;
      if (padLast[n] === undefined) padLast[n] = now;
      if (now - padLast[n] < p.everyMin * 60000) continue;
      padLast[n] = now;
      db.padEvent = { n, seq: ((db.padEvent && db.padEvent.seq) || 0) + 1, at: now };
      await saveDb(db);
      break; // one spot per tick, so two spots never overwrite each other
    }
  } catch (e) { console.error("pad scheduler:", e.message); } finally { padTickBusy = false; }
}, 5000);

// Pressing a pad bumps `seq`; listeners poll /api/playlist and play the spot over the show.
app.post("/api/admin/pads/:n/fire", requireAdmin, wrap(async (req, res) => {
  const n = padIndex(req);
  const db = await loadDb();
  if (n < 0 || !padList(db)[n]) return res.status(400).json({ error: "Bouton sa a vid." });
  db.padEvent = { n, seq: ((db.padEvent && db.padEvent.seq) || 0) + 1, at: Date.now() };
  await saveDb(db);
  res.json(db.padEvent);
}));

app.get("/api/admin/samples", requireAdmin, wrap(async (req, res) => {
  res.json({ samples: (await loadDb()).samples.map((s) => ({ ...s, audioUrl: storage.url(s.audio) })) });
}));

app.post("/api/admin/samples", requireAdmin, express.json(), wrap(async (req, res) => {
  const b = req.body || {};
  const e = await checkKey(b.audioKey, "sample");
  if (e) return res.status(400).json({ error: e });
  const db = await loadDb();
  const sample = {
    id: crypto.randomBytes(6).toString("hex"),
    name: String(b.name || "").trim().slice(0, 100) || String(b.audioName || "sample").replace(/\.[a-z0-9]+$/i, "").slice(0, 100),
    audio: b.audioKey,
    size: await storage.size(b.audioKey),
    durationSec: Number(b.durationSec) || 0,
    createdAt: new Date().toISOString(),
  };
  db.samples.unshift(sample);
  await saveDb(db);
  res.json({ ...sample, audioUrl: storage.url(sample.audio) });
}));

app.delete("/api/admin/samples/:id", requireAdmin, wrap(async (req, res) => {
  const db = await loadDb();
  const s = db.samples.find((x) => x.id === req.params.id);
  if (s) {
    db.samples = db.samples.filter((x) => x.id !== s.id);
    await saveDb(db);
    await storage.remove(s.audio);
  }
  res.json({ ok: true });
}));

// local-disk fallback: serve uploaded files (Range supported)
if (!useR2) app.use("/media", express.static(UPLOAD_DIR, { index: false, dotfiles: "deny" }));

// ---------- pages ----------
app.get("/", (req, res) => res.sendFile(path.join(__dirname, "index.html")));
app.get("/timeline.js", (req, res) => res.type("js").sendFile(path.join(__dirname, "timeline.js")));
app.get("/djplayer.js", (req, res) => res.type("js").sendFile(path.join(__dirname, "djplayer.js")));
app.get("/admin", (req, res) => res.sendFile(path.join(__dirname, "admin.html")));

app.use((err, req, res, next) => {
  console.error(err);
  const storageDown = /cloudflare/i.test(err.message || "") || ["InternalError", "ServiceUnavailable", "SlowDown"].includes(err.name);
  res.status(err.status || 500).json({ error: storageDown ? "Estokaj la (Cloudflare R2) pa reponn pou kounye a. Eseye ankò nan kèk segonn." : err.message || "Erè sèvè." });
});

const server = app.listen(PORT, "0.0.0.0", () => {
  console.log(`Radio Envox ap kouri sou pò ${PORT} (estokaj: ${useR2 ? "Cloudflare R2" : "disk lokal"})`);
  if (!ADMIN_PASSWORD) console.warn("ADMIN_PASSWORD pa defini: koneksyon admin dezaktive.");
});

// ---------- live voice: the admin's microphone, relayed to every listener ----------
// Admin sends {type:"start"|"stop"} as text and 16 kHz mono Int16 PCM chunks as binary; listeners get the same.
const VOICE_RATE = 16000;
const voice = { admin: null, on: false, listeners: new Set() };
const voiceWss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 });
const voiceState = () => JSON.stringify({ type: voice.on ? "start" : "stop", rate: VOICE_RATE });
function voiceBroadcast(data, isBinary) {
  for (const l of voice.listeners) {
    if (l.readyState === 1 && l.bufferedAmount < 256 * 1024) l.send(data, { binary: isBinary });
  }
}
function voiceCount() { // tell the admin how many listeners are connected to the voice channel
  if (voice.admin && voice.admin.readyState === 1) voice.admin.send(JSON.stringify({ type: "listeners", n: voice.listeners.size }));
}
function voiceSet(on) {
  if (voice.on === on) return;
  voice.on = on;
  voiceBroadcast(voiceState(), false);
}
server.on("upgrade", (req, socket, head) => {
  if (req.url.startsWith("/api/dj")) return; // handled below
  if (!req.url.startsWith("/api/voice")) return socket.destroy();
  const wantsAdmin = req.url.includes("role=admin");
  if (wantsAdmin && !isAdmin(req)) { socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n"); return socket.destroy(); }
  socket.setNoDelay(true); // send small audio chunks at once, no Nagle batching
  voiceWss.handleUpgrade(req, socket, head, (ws) => {
    ws.alive = true;
    ws.on("pong", () => { ws.alive = true; });
    if (wantsAdmin) {
      if (voice.admin && voice.admin !== ws) { try { voice.admin.close(); } catch (e) {} }
      voice.admin = ws;
      voiceCount();
      ws.on("message", (data, isBinary) => {
        if (voice.admin !== ws) return;
        if (isBinary) { if (voice.on) voiceBroadcast(data, true); return; }
        try { const m = JSON.parse(data.toString()); if (m.type === "start") voiceSet(true); else if (m.type === "stop") voiceSet(false); } catch (e) {}
      });
      ws.on("close", () => { if (voice.admin === ws) { voice.admin = null; voiceSet(false); } });
    } else {
      voice.listeners.add(ws);
      voiceCount();
      ws.send(voiceState());
      ws.on("message", () => {});
      ws.on("close", () => { voice.listeners.delete(ws); voiceCount(); });
    }
    ws.on("error", () => {});
  });
});
setInterval(() => { // drop dead connections and keep idle ones open through the proxy
  for (const ws of voiceWss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch (e) {} }
}, 25000);

// ---------- VirtualDJ on air: the admin's audio input (a virtual cable fed by VirtualDJ), relayed to every listener ----------
// Admin sends {type:"start"|"stop", rate, channels} as text and Opus packets as binary; listeners get the same.
const dj = { admin: null, on: false, rate: 48000, channels: 2, listeners: new Set() };
const djWss = new WebSocketServer({ noServer: true, maxPayload: 256 * 1024 });
const djState = () => JSON.stringify({ type: dj.on ? "start" : "stop", rate: dj.rate, channels: dj.channels });
function djBroadcast(data, isBinary) {
  for (const l of dj.listeners) if (l.readyState === 1 && l.bufferedAmount < 512 * 1024) l.send(data, { binary: isBinary });
}
function djCount() {
  if (dj.admin && dj.admin.readyState === 1) dj.admin.send(JSON.stringify({ type: "listeners", n: dj.listeners.size }));
}
function djSet(on) {
  if (dj.on === on) return;
  dj.on = on;
  djBroadcast(djState(), false);
}
server.on("upgrade", (req, socket, head) => {
  if (!req.url.startsWith("/api/dj")) return;
  const wantsAdmin = req.url.includes("role=admin");
  if (wantsAdmin && !isAdmin(req)) { socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n"); return socket.destroy(); }
  socket.setNoDelay(true);
  djWss.handleUpgrade(req, socket, head, (ws) => {
    ws.alive = true;
    ws.on("pong", () => { ws.alive = true; });
    if (wantsAdmin) {
      if (dj.admin && dj.admin !== ws) { try { dj.admin.close(); } catch (e) {} }
      dj.admin = ws;
      djCount();
      ws.on("message", (data, isBinary) => {
        if (dj.admin !== ws) return;
        if (isBinary) { if (dj.on) djBroadcast(data, true); return; }
        try {
          const m = JSON.parse(data.toString());
          if (m.type === "start") { dj.rate = Number(m.rate) || 48000; dj.channels = Number(m.channels) === 1 ? 1 : 2; dj.on = false; djSet(true); }
          else if (m.type === "stop") djSet(false);
        } catch (e) {}
      });
      ws.on("close", () => { if (dj.admin === ws) { dj.admin = null; djSet(false); } });
    } else {
      dj.listeners.add(ws);
      djCount();
      ws.send(djState());
      ws.on("message", () => {});
      ws.on("close", () => { dj.listeners.delete(ws); djCount(); });
    }
    ws.on("error", () => {});
  });
});
setInterval(() => {
  for (const ws of djWss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch (e) {} }
}, 25000);
