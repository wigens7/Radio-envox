const express = require("express");
const multer = require("multer");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");

const app = express();
const PORT = process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, "data");
const UPLOAD_DIR = path.join(DATA_DIR, "uploads");
const DB_FILE = path.join(DATA_DIR, "db.json");
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD || "";
const SESSION_SECRET = process.env.SESSION_SECRET || ADMIN_PASSWORD;
const SLOTS = 24;
const SESSION_MS = 12 * 60 * 60 * 1000;

fs.mkdirSync(UPLOAD_DIR, { recursive: true });

// ---------- tiny JSON store ----------
function loadDb() {
  try {
    return JSON.parse(fs.readFileSync(DB_FILE, "utf8"));
  } catch {
    return { shows: {}, samples: [] };
  }
}
function saveDb(db) {
  const tmp = DB_FILE + ".tmp";
  fs.writeFileSync(tmp, JSON.stringify(db, null, 2));
  fs.renameSync(tmp, DB_FILE);
}
function removeFile(name) {
  if (!name) return;
  fs.unlink(path.join(UPLOAD_DIR, path.basename(name)), () => {});
}

// ---------- admin session (signed cookie) ----------
const sha = (s) => crypto.createHash("sha256").update(String(s)).digest();
const sign = (v) => crypto.createHmac("sha256", SESSION_SECRET).update(v).digest("hex");

function checkPassword(input) {
  if (!ADMIN_PASSWORD) return false;
  return crypto.timingSafeEqual(sha(input), sha(ADMIN_PASSWORD));
}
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
  const tok = parseCookies(req).envox_admin || "";
  const [exp, sig] = tok.split(".");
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
function tooManyFails(ip) {
  const f = fails.get(ip);
  return f && f.until > Date.now() && f.n >= 5;
}
function noteFail(ip) {
  const f = fails.get(ip);
  if (!f || f.until < Date.now()) fails.set(ip, { n: 1, until: Date.now() + 15 * 60 * 1000 });
  else f.n++;
}

// ---------- uploads ----------
const storage = multer.diskStorage({
  destination: UPLOAD_DIR,
  filename: (req, file, cb) => {
    const ext = path.extname(file.originalname).toLowerCase().replace(/[^.a-z0-9]/g, "");
    cb(null, crypto.randomBytes(12).toString("hex") + ext);
  },
});
const upload = multer({
  storage,
  limits: { fileSize: 300 * 1024 * 1024 },
  fileFilter: (req, file, cb) => {
    const ext = path.extname(file.originalname).toLowerCase();
    if (file.fieldname === "cover") {
      if (/^image\/(jpeg|png|webp)$/.test(file.mimetype) && [".jpg", ".jpeg", ".png", ".webp"].includes(ext)) return cb(null, true);
      return cb(new Error("Cover a dwe yon imaj JPG, PNG oswa WEBP."));
    }
    if (ext === ".mp3" && /^audio\/(mpeg|mp3)$/.test(file.mimetype)) return cb(null, true);
    cb(new Error("Fichye audio a dwe yon MP3."));
  },
});
const discard = (files) => Object.values(files || {}).flat().forEach((f) => removeFile(f.filename));

// ---------- API ----------
app.use(express.json());

app.get("/api/shows", (req, res) => {
  const db = loadDb();
  const shows = [];
  for (let i = 0; i < SLOTS; i++) shows.push(db.shows[i] ? { slot: i, ...db.shows[i] } : { slot: i, empty: true });
  res.json({ shows });
});

app.get("/api/admin/me", (req, res) => res.json({ admin: isAdmin(req), configured: !!ADMIN_PASSWORD }));

app.post("/api/admin/login", (req, res) => {
  if (!ADMIN_PASSWORD) return res.status(503).json({ error: "ADMIN_PASSWORD pa defini sou sèvè a." });
  if (tooManyFails(req.ip)) return res.status(429).json({ error: "Twòp esè. Eseye ankò nan 15 minit." });
  if (!checkPassword((req.body && req.body.password) || "")) {
    noteFail(req.ip);
    return res.status(401).json({ error: "Modpas la pa bon." });
  }
  fails.delete(req.ip);
  const exp = String(Date.now() + SESSION_MS);
  const secure = req.headers["x-forwarded-proto"] === "https" ? "; Secure" : "";
  res.setHeader("Set-Cookie", `envox_admin=${exp}.${sign(exp)}; HttpOnly; SameSite=Strict; Path=/; Max-Age=${SESSION_MS / 1000}${secure}`);
  res.json({ ok: true });
});

app.post("/api/admin/logout", (req, res) => {
  res.setHeader("Set-Cookie", "envox_admin=; HttpOnly; SameSite=Strict; Path=/; Max-Age=0");
  res.json({ ok: true });
});

const showFields = upload.fields([{ name: "audio", maxCount: 1 }, { name: "cover", maxCount: 1 }]);
app.put("/api/admin/shows/:slot", requireAdmin, showFields, (req, res) => {
  const slot = Number(req.params.slot);
  if (!Number.isInteger(slot) || slot < 0 || slot >= SLOTS) {
    discard(req.files);
    return res.status(400).json({ error: "Slot pa valid." });
  }
  const db = loadDb();
  const old = db.shows[slot];
  const audio = req.files && req.files.audio && req.files.audio[0];
  const cover = req.files && req.files.cover && req.files.cover[0];
  const title = String(req.body.title || "").trim().slice(0, 100);
  if (!title) {
    discard(req.files);
    return res.status(400).json({ error: "Tit emisyon an obligatwa." });
  }
  if (!old && !audio) {
    discard(req.files);
    return res.status(400).json({ error: "Ajoute yon fichye MP3." });
  }
  const show = {
    title,
    host: String(req.body.host || "").trim().slice(0, 100),
    durationSec: Number(req.body.durationSec) || (old && old.durationSec) || 0,
    audio: audio ? audio.filename : old.audio,
    audioName: audio ? audio.originalname : old.audioName,
    cover: cover ? cover.filename : old && old.cover,
    updatedAt: new Date().toISOString(),
  };
  if (!audio && old) show.durationSec = old.durationSec;
  if (audio && old) removeFile(old.audio);
  if (cover && old) removeFile(old.cover);
  db.shows[slot] = show;
  saveDb(db);
  res.json({ slot, ...show });
});

app.delete("/api/admin/shows/:slot", requireAdmin, (req, res) => {
  const slot = Number(req.params.slot);
  const db = loadDb();
  const old = db.shows[slot];
  if (old) {
    removeFile(old.audio);
    removeFile(old.cover);
    delete db.shows[slot];
    saveDb(db);
  }
  res.json({ ok: true });
});

app.get("/api/admin/samples", requireAdmin, (req, res) => res.json({ samples: loadDb().samples }));

app.post("/api/admin/samples", requireAdmin, upload.single("audio"), (req, res) => {
  if (!req.file) return res.status(400).json({ error: "Ajoute yon fichye MP3." });
  const db = loadDb();
  const sample = {
    id: crypto.randomBytes(6).toString("hex"),
    name: String(req.body.name || "").trim().slice(0, 100) || req.file.originalname.replace(/\.mp3$/i, ""),
    audio: req.file.filename,
    size: req.file.size,
    durationSec: Number(req.body.durationSec) || 0,
    createdAt: new Date().toISOString(),
  };
  db.samples.unshift(sample);
  saveDb(db);
  res.json(sample);
});

app.delete("/api/admin/samples/:id", requireAdmin, (req, res) => {
  const db = loadDb();
  const s = db.samples.find((x) => x.id === req.params.id);
  if (s) {
    removeFile(s.audio);
    db.samples = db.samples.filter((x) => x.id !== s.id);
    saveDb(db);
  }
  res.json({ ok: true });
});

// uploaded files (served with Range support so audio can seek)
app.use("/media", express.static(UPLOAD_DIR, { index: false, dotfiles: "deny" }));

// ---------- pages ----------
app.get("/", (req, res) => res.sendFile(path.join(__dirname, "index.html")));
app.get("/admin", (req, res) => res.sendFile(path.join(__dirname, "admin.html")));

// upload / API errors as JSON
app.use((err, req, res, next) => {
  if (req.files) discard(req.files);
  if (req.file) removeFile(req.file.filename);
  const msg = err.code === "LIMIT_FILE_SIZE" ? "Fichye a twò gwo (maks 300 MB)." : err.message || "Erè sèvè.";
  res.status(err.status || 400).json({ error: msg });
});

app.listen(PORT, "0.0.0.0", () => {
  console.log(`Radio Envox ap kouri sou pò ${PORT}`);
  if (!ADMIN_PASSWORD) console.warn("ADMIN_PASSWORD pa defini: koneksyon admin dezaktive.");
});
