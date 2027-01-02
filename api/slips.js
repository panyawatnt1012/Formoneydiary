// Vercel Serverless Function: /api/slips (v35 Complete)
// Zero npm dependencies — Per-owner slip inbox + Short Bill Links with Real Receipt Image OG Previews!
// Persistent storage via Upstash Redis / Vercel KV REST API, with automatic /tmp fallback.

import fs from "fs";
import path from "path";

const NOTIFS_KEY = "mmd_social_notifs_v1";
const LEGACY_KEY = "mmd_slips_v1";
const SHORT_BILLS_KEY = "mmd_short_bills_v1";
const MAX_ITEMS = 100;
const MAX_NOTIFS = 100;
const TMP_SLIPS_FILE = path.join("/tmp", "mmd_slips_fallback_v2.json");
const TMP_BILLS_FILE = path.join("/tmp", "mmd_short_bills_fallback_v1.json");
const TMP_SOCIAL_FILE = path.join("/tmp", "mmd_social_fallback_v3.json");

function getRedisConfig() {
  const url = (
    process.env.KV_REST_API_URL ||
    process.env.UPSTASH_REDIS_REST_URL ||
    process.env.REDIS_REST_API_URL ||
    ""
  ).replace(/\/+$/, "");
  const token =
    process.env.KV_REST_API_TOKEN ||
    process.env.UPSTASH_REDIS_REST_TOKEN ||
    process.env.REDIS_REST_API_TOKEN ||
    "";
  return url && token ? { url, token } : null;
}

async function redisCmd(cfg, args) {
  const resp = await fetch(cfg.url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${cfg.token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify(args),
  });
  if (!resp.ok) throw new Error(`Redis error ${resp.status}`);
  const data = await resp.json();
  return data.result;
}

function normCode(raw) {
  return String(raw || "")
    .trim()
    .toUpperCase()
    .replace(/[^A-Z0-9_-]/g, "")
    .slice(0, 24);
}

function normBillKey(raw) {
  return String(raw || "")
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]/g, "")
    .slice(0, 24);
}

function makeShortId() {
  const chars = "abcdefghjkmnpqrstuvwxyz23456789";
  let out = "b";
  for (let i = 0; i < 7; i++) {
    out += chars[Math.floor(Math.random() * chars.length)];
  }
  return out;
}

function escHtml(str) {
  return String(str || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function ownerKey(ownerCode) {
  return ownerCode ? `mmd_slips_v2:${ownerCode}` : LEGACY_KEY;
}

function getMemStore() {
  if (!globalThis.__mmdSlipsByOwner) {
    let loaded = null;
    try {
      if (fs.existsSync(TMP_SLIPS_FILE)) {
        loaded = JSON.parse(fs.readFileSync(TMP_SLIPS_FILE, "utf-8"));
      }
    } catch {}
    globalThis.__mmdSlipsByOwner =
      loaded && typeof loaded === "object" && !Array.isArray(loaded) ? loaded : {};
  }
  return globalThis.__mmdSlipsByOwner;
}

function flushMemStore() {
  try {
    fs.writeFileSync(TMP_SLIPS_FILE, JSON.stringify(getMemStore()), "utf-8");
  } catch {}
}

function getMemBills() {
  if (!globalThis.__mmdShortBills) {
    let loaded = null;
    try {
      if (fs.existsSync(TMP_BILLS_FILE)) {
        loaded = JSON.parse(fs.readFileSync(TMP_BILLS_FILE, "utf-8"));
      }
    } catch {}
    globalThis.__mmdShortBills =
      loaded && typeof loaded === "object" && !Array.isArray(loaded) ? loaded : {};
  }
  return globalThis.__mmdShortBills;
}

function flushMemBills() {
  try {
    fs.writeFileSync(TMP_BILLS_FILE, JSON.stringify(getMemBills()), "utf-8");
  } catch {}
}

async function saveShortBill(redis, shortId, doc) {
  if (redis) {
    await redisCmd(redis, ["HSET", SHORT_BILLS_KEY, shortId, JSON.stringify(doc)]);
    return "redis";
  }
  const bills = getMemBills();
  bills[shortId] = doc;
  const keys = Object.keys(bills);
  if (keys.length > 200) {
    keys
      .sort((a, b) => (bills[a]?.createdAt || 0) - (bills[b]?.createdAt || 0))
      .slice(0, keys.length - 200)
      .forEach((k) => { delete bills[k]; });
  }
  flushMemBills();
  return "memory";
}

async function loadShortBill(redis, shortId) {
  if (!shortId) return null;
  if (redis) {
    const raw = await redisCmd(redis, ["HGET", SHORT_BILLS_KEY, shortId]);
    if (!raw) return null;
    try {
      return typeof raw === "string" ? JSON.parse(raw) : raw;
    } catch {
      return null;
    }
  }
  const bills = getMemBills();
  return bills[shortId] || null;
}

function getOrigin(req) {
  const proto = String(req.headers["x-forwarded-proto"] || "https").split(",")[0].trim();
  const host = String(req.headers["x-forwarded-host"] || req.headers.host || "formoneydiary.vercel.app").split(",")[0].trim();
  return `${proto}://${host}`;
}

function buildOgBillHtml(origin, shortId, doc) {
  const pb = doc?.payload || {};
  const titleRaw = String(pb.t || "ใบเรียกเก็บเงิน").trim() || "ใบเรียกเก็บเงิน";
  const friends = Array.isArray(pb.fr) ? pb.fr : [];
  const pendingAmt = friends
    .filter((f) => !f.s)
    .reduce((s, f) => s + (Number(f.a) || 0), 0);
  const totalAmt = pendingAmt > 0
    ? pendingAmt
    : friends.reduce((s, f) => s + (Number(f.a) || 0), 0);
  const amtText = totalAmt > 0 ? `฿${(Math.round(totalAmt * 100) / 100).toLocaleString("th-TH")}` : "";
  const friendNames = friends.map((f) => f.n).filter(Boolean).slice(0, 3).join(", ");
  const ogTitle = amtText
    ? `ใบเรียกเก็บเงิน · ${titleRaw} (${amtText})`
    : `ใบเรียกเก็บเงิน · ${titleRaw}`;
  const ogDesc = [
    friendNames ? `ถึง: ${friendNames}` : "",
    pb.dt ? `กำหนด ${pb.dt}` : "",
    "แตะเพื่อดูรายการ เลขบัญชี และแนบสลิปโอนเงิน",
  ].filter(Boolean).join(" · ");

  const pageUrl = `${origin}/api/slips?v=${encodeURIComponent(shortId)}`;
  const imgUrl = `${origin}/api/slips?img=${encodeURIComponent(shortId)}&ext=.jpg`;
  const appTarget = `${origin}/?bid=${encodeURIComponent(shortId)}`;

  return `<!DOCTYPE html>
<html lang="th">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>${escHtml(ogTitle)}</title>
  <meta name="description" content="${escHtml(ogDesc)}" />
  <meta property="og:type" content="website" />
  <meta property="og:site_name" content="MY MONEY DIARY" />
  <meta property="og:title" content="${escHtml(ogTitle)}" />
  <meta property="og:description" content="${escHtml(ogDesc)}" />
  <meta property="og:url" content="${escHtml(pageUrl)}" />
  <meta property="og:image" content="${escHtml(imgUrl)}" />
  <meta property="og:image:secure_url" content="${escHtml(imgUrl)}" />
  <meta property="og:image:type" content="image/jpeg" />
  <meta property="og:image:width" content="720" />
  <meta property="og:image:height" content="480" />
  <meta name="twitter:card" content="summary_large_image" />
  <meta name="twitter:title" content="${escHtml(ogTitle)}" />
  <meta name="twitter:description" content="${escHtml(ogDesc)}" />
  <meta name="twitter:image" content="${escHtml(imgUrl)}" />
  <style>
    body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#FFF7FA;font-family:-apple-system,BlinkMacSystemFont,sans-serif;color:#514A4C;padding:20px;box-sizing:border-box}
    .card{width:100%;max-width:380px;background:#fff;border-radius:28px;padding:22px;box-shadow:0 10px 30px rgba(217,108,138,.12);border:1.5px solid #F1E3E8;text-align:center}
    img{width:100%;border-radius:16px;border:1px solid #F1E3E8;margin-bottom:14px}
    .btn{display:inline-block;margin-top:12px;background:#D96C8A;color:#fff;text-decoration:none;font-weight:800;font-size:14px;padding:12px 24px;border-radius:999px}
  </style>
</head>
<body>
  <div class="card">
    ${doc?.previewImg ? `<img src="${escHtml(imgUrl)}" alt="Bill Preview" />` : ""}
    <div style="font-size:15px;font-weight:800;color:#D96C8A">${escHtml(ogTitle)}</div>
    <div style="font-size:12px;color:#8A7F83;margin-top:6px">กำลังเปิดหน้าเรียกเก็บเงินและแนบสลิป...</div>
    <a class="btn" href="${escHtml(appTarget)}">เปิดหน้าใบเรียกเก็บเงิน</a>
  </div>
  <script>window.location.replace(${JSON.stringify(appTarget)});</script>
</body>
</html>`;
}

async function pushOwnerNotification(redis, ownerCode, rec) {
  if (!ownerCode) return;
  const ntfItem = {
    id: `ntf_slip_${rec.id}`,
    type: "debt_repay",
    title: `${rec.friendName} แนบสลิปโอนเงิน ฿${Number(rec.amount || 0).toLocaleString("th-TH")}`,
    body: `${rec.title} · แตะเพื่อดูสลิป`,
    refType: "slip_inbox",
    refId: rec.id,
    fromCode: "",
    fromName: rec.friendName,
    meta: { billId: rec.billId, amount: rec.amount, slipId: rec.id },
    time: rec.time || "",
    createdAt: Date.now(),
    read: false,
  };

  if (redis) {
    try {
      const raw = await redisCmd(redis, ["HGET", NOTIFS_KEY, ownerCode]);
      let existing = [];
      if (raw) {
        try {
          existing = typeof raw === "string" ? JSON.parse(raw) : raw;
          if (!Array.isArray(existing)) existing = [];
        } catch {
          existing = [];
        }
      }
      if (!existing.some((x) => x && x.id === ntfItem.id)) {
        const next = [ntfItem, ...existing].slice(0, MAX_NOTIFS);
        await redisCmd(redis, ["HSET", NOTIFS_KEY, ownerCode, JSON.stringify(next)]);
      }
    } catch {}
    return;
  }

  try {
    let store = globalThis.__mmdSocialStore;
    if (!store) {
      let loaded = null;
      try {
        if (fs.existsSync(TMP_SOCIAL_FILE)) {
          loaded = JSON.parse(fs.readFileSync(TMP_SOCIAL_FILE, "utf-8"));
        }
      } catch {}
      store = loaded && typeof loaded === "object" ? loaded : {};
    }
    if (!store.notifs || typeof store.notifs !== "object") store.notifs = {};
    const existing = Array.isArray(store.notifs[ownerCode]) ? store.notifs[ownerCode] : [];
    if (!existing.some((x) => x && x.id === ntfItem.id)) {
      store.notifs[ownerCode] = [ntfItem, ...existing].slice(0, MAX_NOTIFS);
      globalThis.__mmdSocialStore = store;
      fs.writeFileSync(TMP_SOCIAL_FILE, JSON.stringify(store), "utf-8");
    }
  } catch {}
}

export default async function handler(req, res) {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");

  if (req.method === "OPTIONS") {
    return res.status(200).end();
  }

  const redis = getRedisConfig();
  const storage = redis ? "redis" : "memory";

  try {
    if (req.method === "GET") {
      // 1. Serve bill receipt preview image for LINE / Messenger / iMessage OG Card
      const imgId = normBillKey(req.query?.img || req.query?.billImg);
      if (imgId) {
        const doc = await loadShortBill(redis, imgId);
        if (doc?.previewImg && typeof doc.previewImg === "string") {
          const m = doc.previewImg.match(/^data:(image\/[a-zA-Z0-9.+-]+);base64,(.+)$/);
          if (m) {
            const buf = Buffer.from(m[2], "base64");
            res.setHeader("Content-Type", m[1]);
            res.setHeader("Cache-Control", "public, max-age=86400, s-maxage=86400");
            return res.status(200).send(buf);
          }
        }
        return res.status(404).end();
      }

      // 2. Serve Open Graph HTML page for LINE preview + instant redirect to /?bid=...
      const viewId = normBillKey(req.query?.v || req.query?.viewBill);
      if (viewId) {
        const doc = await loadShortBill(redis, viewId);
        const origin = getOrigin(req);
        res.setHeader("Content-Type", "text/html; charset=utf-8");
        res.setHeader("Cache-Control", "no-store, max-age=0");
        return res.status(200).send(buildOgBillHtml(origin, viewId, doc));
      }

      // 3. Return bill JSON payload when friend's browser loads /?bid=...
      const getBillId = normBillKey(req.query?.getBill);
      if (getBillId) {
        res.setHeader("Cache-Control", "no-store, max-age=0");
        const doc = await loadShortBill(redis, getBillId);
        if (!doc || !doc.payload) {
          return res.status(404).json({ ok: false, error: "ไม่พบข้อมูลใบเรียกเก็บเงินนี้" });
        }
        return res.status(200).json({ ok: true, storage, payload: doc.payload, previewImg: doc.previewImg || "" });
      }

      // 4. Default: list ONLY slips belonging to ownerCode
      res.setHeader("Cache-Control", "no-store, max-age=0");
      const ownerCode = normCode(req.query?.ownerCode);
      if (!ownerCode) {
        return res.status(200).json({ ok: true, storage, slips: [] });
      }
      const key = ownerKey(ownerCode);

      if (redis) {
        const raw = (await redisCmd(redis, ["LRANGE", key, 0, MAX_ITEMS - 1])) || [];
        const slips = raw
          .map((item) => {
            try {
              return typeof item === "string" ? JSON.parse(item) : item;
            } catch {
              return null;
            }
          })
          .filter((x) => x && (!x.ownerCode || normCode(x.ownerCode) === ownerCode));
        return res.status(200).json({ ok: true, storage: "redis", slips });
      }

      const mem = getMemStore();
      const list = Array.isArray(mem[ownerCode]) ? mem[ownerCode] : [];
      return res.status(200).json({ ok: true, storage: "memory", slips: list });
    }

    if (req.method === "POST") {
      res.setHeader("Cache-Control", "no-store, max-age=0");
      let body = req.body;
      if (typeof body === "string") {
        try { body = JSON.parse(body); } catch { body = {}; }
      }

      // Action A: Create short bill link + save preview receipt image
      if (body && body.action === "createShortBill") {
        const payload = body.payload;
        if (!payload || typeof payload !== "object") {
          return res.status(400).json({ ok: false, error: "Missing bill payload" });
        }
        const previewImg = typeof body.previewImg === "string" && body.previewImg.startsWith("data:image/")
          ? body.previewImg.slice(0, 600000)
          : "";
        const shortId = makeShortId();
        const doc = {
          id: shortId,
          payload,
          previewImg,
          createdAt: Date.now(),
        };
        const usedStorage = await saveShortBill(redis, shortId, doc);
        const origin = getOrigin(req);
        return res.status(200).json({
          ok: true,
          storage: usedStorage,
          shortId,
          url: `${origin}/api/slips?v=${shortId}`,
          prettyUrl: `${origin}/b/${shortId}`,
          imgUrl: `${origin}/api/slips?img=${shortId}&ext=.jpg`,
        });
      }

      // Action B: Friend submits a payment slip addressed to ownerCode
      if (!body || !body.billId) {
        return res.status(400).json({ ok: false, error: "Missing billId" });
      }

      const ownerCode = normCode(body.ownerCode);
      const rec = {
        id: String(body.id || `slip-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`),
        billId: String(body.billId),
        ownerCode,
        friendId: String(body.friendId || ""),
        friendName: String(body.friendName || "เพื่อน").slice(0, 60),
        title: String(body.title || "ใบเรียกเก็บเงิน").slice(0, 100),
        amount: Number(body.amount) || 0,
        slipImg: typeof body.slipImg === "string" ? body.slipImg : "",
        time: String(body.time || ""),
        date: String(body.date || ""),
        createdAt: Date.now(),
      };

      const key = ownerKey(ownerCode);

      if (redis) {
        await redisCmd(redis, ["LPUSH", key, JSON.stringify(rec)]);
        await redisCmd(redis, ["LTRIM", key, 0, MAX_ITEMS - 1]);
        await pushOwnerNotification(redis, ownerCode, rec);
        return res.status(200).json({ ok: true, storage: "redis", id: rec.id, ownerCode });
      }

      const mem = getMemStore();
      const bucket = ownerCode || "_legacy";
      if (!Array.isArray(mem[bucket])) mem[bucket] = [];
      mem[bucket].unshift(rec);
      if (mem[bucket].length > MAX_ITEMS) mem[bucket].length = MAX_ITEMS;
      flushMemStore();
      await pushOwnerNotification(null, ownerCode, rec);
      return res.status(200).json({ ok: true, storage: "memory", id: rec.id, ownerCode });
    }

    if (req.method === "DELETE") {
      res.setHeader("Cache-Control", "no-store, max-age=0");
      const targetId = String(req.query?.id || "");
      const ownerCode = normCode(req.query?.ownerCode);
      if (!targetId) {
        return res.status(400).json({ ok: false, error: "Missing id" });
      }

      const key = ownerKey(ownerCode);
      if (redis) {
        const raw = (await redisCmd(redis, ["LRANGE", key, 0, MAX_ITEMS - 1])) || [];
        const kept = raw.filter((item) => {
          try {
            const parsed = typeof item === "string" ? JSON.parse(item) : item;
            return String(parsed?.id) !== targetId;
          } catch {
            return true;
          }
        });
        await redisCmd(redis, ["DEL", key]);
        if (kept.length > 0) {
          await redisCmd(redis, ["RPUSH", key, ...kept]);
        }
        return res.status(200).json({ ok: true, storage: "redis", deleted: targetId });
      }

      const mem = getMemStore();
      const bucket = ownerCode || "_legacy";
      if (Array.isArray(mem[bucket])) {
        const idx = mem[bucket].findIndex((x) => String(x.id) === targetId);
        if (idx !== -1) {
          mem[bucket].splice(idx, 1);
          flushMemStore();
        }
      }
      return res.status(200).json({ ok: true, storage: "memory", deleted: targetId });
    }

    return res.status(405).json({ ok: false, error: "Method not allowed" });
  } catch (err) {
    return res.status(500).json({ ok: false, error: String(err?.message || err) });
  }
}

export const config = {
  api: {
    bodyParser: {
      sizeLimit: "4mb",
    },
  },
};
