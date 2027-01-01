// Vercel Serverless Function: /api/slips (v32 Complete)
// Vercel Serverless Function: /api/slips
// Zero npm dependencies — Per-owner slip inbox with Redis/Vercel KV + /tmp fallback
// Also pushes real-time notification directly to the bill owner's social notifications!

import fs from "fs";
import path from "path";

const NOTIFS_KEY = "mmd_social_notifs_v1";
const LEGACY_KEY = "mmd_slips_v1";
const MAX_ITEMS = 100;
const MAX_NOTIFS = 100;
const TMP_SLIPS_FILE = path.join("/tmp", "mmd_slips_fallback_v2.json");
const TMP_SOCIAL_FILE = path.join("/tmp", "mmd_social_fallback_v3.json");

function getRedisConfig() {
  const url = (
    process.env.KV_REST_API_URL ||
    process.env.UPSTASH_REDIS_REST_URL ||
    ""
  ).replace(/\/+$/, "");
  const token =
    process.env.KV_REST_API_TOKEN ||
    process.env.UPSTASH_REDIS_REST_TOKEN ||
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

  // Also push to shared /tmp social store if running in memory fallback mode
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
  res.setHeader("Cache-Control", "no-store, max-age=0");

  if (req.method === "OPTIONS") {
    return res.status(200).end();
  }

  const redis = getRedisConfig();
  const storage = redis ? "redis" : "memory";

  try {
    // GET /api/slips?ownerCode=XXX -> list ONLY slips belonging to this owner
    if (req.method === "GET") {
      const ownerCode = normCode(req.query?.ownerCode);
      // Require ownerCode so random/friend browsers never receive someone else's slips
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

    // POST /api/slips -> friend submits a payment slip addressed to ownerCode
    if (req.method === "POST") {
      let body = req.body;
      if (typeof body === "string") {
        try { body = JSON.parse(body); } catch { body = {}; }
      }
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

    // DELETE /api/slips?id=xxx&ownerCode=XXX -> remove a slip from owner's inbox
    if (req.method === "DELETE") {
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
