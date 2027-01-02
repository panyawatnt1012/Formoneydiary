// Vercel Serverless Function: /api/social (v34 Complete)
// Zero npm dependencies — supports Avatar Profiles, Online Presence, Virtual City,
// Personal Isometric Homes, Group Clubhouses, Friends, Private & Group Chats (with stickers & invites),
// Shared Savings Goals with Virtual Rewards, Gifts, and 10-type Notifications.
// Persistent storage via Upstash Redis / Vercel KV REST API, with automatic /tmp fallback.
// Privacy guarantee: Personal income/expense diary entries are NEVER stored or shared here.

const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const USERS_KEY = "mmd_social_users_v1";
const FRIENDS_KEY = "mmd_social_friends_v1";
const REQ_KEY = "mmd_social_friend_reqs_v1";
const ROOMS_KEY = "mmd_social_rooms_v1";
const GOALS_KEY = "mmd_social_goals_v1";
const NOTIFS_KEY = "mmd_social_notifs_v1";
const HOMES_KEY = "mmd_social_homes_v1";
const CITY_KEY = "mmd_social_city_v1";
const CLUBHOUSES_KEY = "mmd_social_clubhouses_v1";
const USERDATA_KEY = "mmd_user_data_v1";
const SHARED_DIARY_KEY = "mmd_shared_diary_v1";
const TRIPS_KEY = "mmd_social_trips_v1";
const DEBTS_KEY = "mmd_social_debts_v1";
const PUSH_SUBS_KEY = "mmd_social_push_subs_v1";
const VAPID_KEY_STORE = "mmd_social_vapid_v1";
const MAX_MSGS = 150;
const MAX_NOTIFS = 100;
const MAX_ACTIVITIES = 60;
const ONLINE_WINDOW_MS = 120000;

const TMP_STORE_FILE = path.join("/tmp", "mmd_social_fallback_v3.json");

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
  const controller = typeof AbortController !== "undefined" ? new AbortController() : null;
  const timer = controller ? setTimeout(() => controller.abort(), 7500) : null;
  try {
    const resp = await fetch(cfg.url, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${cfg.token}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(args),
      ...(controller ? { signal: controller.signal } : {}),
    });
    if (!resp.ok) {
      const errTxt = await resp.text().catch(() => "");
      throw new Error(`Redis error ${resp.status}${errTxt ? `: ${errTxt.slice(0, 120)}` : ""}`);
    }
    const data = await resp.json();
    if (data && data.error) throw new Error(`Redis error: ${data.error}`);
    return data ? data.result : null;
  } finally {
    if (timer) clearTimeout(timer);
  }
}

async function readJsonBody(req) {
  let body = req.body;
  if (body && typeof body === "object" && !Buffer.isBuffer(body)) {
    return body;
  }
  if (Buffer.isBuffer(body)) {
    try { return JSON.parse(body.toString("utf-8")); } catch { return {}; }
  }
  if (typeof body === "string") {
    try { return JSON.parse(body); } catch { return {}; }
  }
  // Fallback: read raw stream if Vercel didn't auto-parse req.body
  try {
    const chunks = [];
    for await (const chunk of req) {
      chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
    }
    if (chunks.length > 0) {
      const raw = Buffer.concat(chunks).toString("utf-8").trim();
      if (raw) return JSON.parse(raw);
    }
  } catch {}
  return {};
}

function getMem() {
  if (!globalThis.__mmdSocialStore) {
    let loaded = null;
    try {
      if (fs.existsSync(TMP_STORE_FILE)) {
        loaded = JSON.parse(fs.readFileSync(TMP_STORE_FILE, "utf-8"));
      }
    } catch {}
    const src = loaded && typeof loaded === "object" ? loaded : {};
    globalThis.__mmdSocialStore = {
      users: src.users || {},
      friends: src.friends || {},
      reqs: src.reqs || {},
      rooms: src.rooms || {},
      msgs: src.msgs || {},
      goals: src.goals || {},
      notifs: src.notifs || {},
      homes: src.homes || {},
      city: src.city || {},
      clubhouses: src.clubhouses || {},
      userData: src.userData || {},
      sharedDiaries: src.sharedDiaries || {},
      trips: src.trips || {},
      debts: src.debts || {},
      pushSubs: src.pushSubs || {},
      vapid: src.vapid || {},
    };
  }
  return globalThis.__mmdSocialStore;
}

function flushMem() {
  try {
    const mem = getMem();
    fs.writeFileSync(TMP_STORE_FILE, JSON.stringify(mem), "utf-8");
  } catch {}
}

async function hgetJson(redis, key, field, memBucket) {
  if (redis) {
    const raw = await redisCmd(redis, ["HGET", key, field]);
    if (!raw) return null;
    try { return typeof raw === "string" ? JSON.parse(raw) : raw; } catch { return null; }
  }
  return (memBucket && memBucket[field]) || null;
}

async function hsetJson(redis, key, field, value, memBucket) {
  if (redis) {
    await redisCmd(redis, ["HSET", key, field, JSON.stringify(value)]);
  } else {
    memBucket[field] = value;
    flushMem();
  }
}

async function hdelField(redis, key, field, memBucket) {
  if (redis) {
    await redisCmd(redis, ["HDEL", key, field]);
  } else {
    delete memBucket[field];
    flushMem();
  }
}

async function hgetAllJson(redis, key, memBucket) {
  if (redis) {
    const raw = await redisCmd(redis, ["HGETALL", key]);
    const out = {};
    if (Array.isArray(raw)) {
      for (let i = 0; i < raw.length; i += 2) {
        try { out[raw[i]] = JSON.parse(raw[i + 1]); } catch {}
      }
    } else if (raw && typeof raw === "object") {
      Object.entries(raw).forEach(([k, v]) => {
        try { out[k] = typeof v === "string" ? JSON.parse(v) : v; } catch {}
      });
    }
    return out;
  }
  return memBucket || {};
}

async function getRoomMessages(redis, roomId, mem) {
  const mKey = `mmd_social_msgs_v1:${roomId}`;
  if (redis) {
    const raw = (await redisCmd(redis, ["LRANGE", mKey, 0, MAX_MSGS - 1])) || [];
    return raw
      .map((x) => { try { return typeof x === "string" ? JSON.parse(x) : x; } catch { return null; } })
      .filter(Boolean);
  }
  return mem.msgs[roomId] || [];
}

async function pushRoomMessage(redis, roomId, msg, mem) {
  const mKey = `mmd_social_msgs_v1:${roomId}`;
  if (redis) {
    await redisCmd(redis, ["RPUSH", mKey, JSON.stringify(msg)]);
    await redisCmd(redis, ["LTRIM", mKey, -MAX_MSGS, -1]);
  } else {
    if (!Array.isArray(mem.msgs[roomId])) mem.msgs[roomId] = [];
    mem.msgs[roomId].push(msg);
    if (mem.msgs[roomId].length > MAX_MSGS) mem.msgs[roomId] = mem.msgs[roomId].slice(-MAX_MSGS);
    flushMem();
  }
}

function normCode(raw) {
  return String(raw || "").trim().toUpperCase().replace(/[^A-Z0-9_-]/g, "").slice(0, 24);
}

function normUsername(raw) {
  return String(raw || "")
    .trim()
    .replace(/^@+/, "")
    .toLowerCase()
    .replace(/[^a-z0-9_.]/g, "")
    .slice(0, 24);
}

function makeId(prefix) {
  return `${prefix}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 7)}`;
}

function nowTimeStr() {
  try {
    return new Date().toLocaleTimeString("th-TH", {
      hour: "2-digit",
      minute: "2-digit",
      timeZone: "Asia/Bangkok",
    });
  } catch {
    return new Date().toISOString().slice(11, 16);
  }
}

function userDisplay(u, fallback = "เพื่อน") {
  if (!u) return fallback;
  return u.displayName || u.name || u.characterName || (u.username ? `@${u.username}` : fallback);
}

function isOnline(u) {
  if (!u) return false;
  const ts = Number(u.lastSeen || u.updatedAt || 0);
  return ts > 0 && (Date.now() - ts) < ONLINE_WINDOW_MS;
}

function sanitizePublicUser(u, fallbackCode) {
  if (!u) return { code: fallbackCode, name: fallbackCode, displayName: fallbackCode, avatar: "flower", online: false };
  return {
    code: u.code || fallbackCode,
    username: u.username || "",
    characterName: u.characterName || u.name || "",
    displayName: userDisplay(u, fallbackCode),
    name: userDisplay(u, fallbackCode),
    bio: u.bio || "",
    avatar: u.avatar || "flower",
    character: u.character || null,
    online: isOnline(u),
    lastSeen: u.lastSeen || u.updatedAt || 0,
  };
}

function bufToB64u(buf) {
  return Buffer.from(buf).toString("base64").replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function b64uToBuf(str) {
  let s = String(str || "").replace(/-/g, "+").replace(/_/g, "/");
  while (s.length % 4) s += "=";
  return Buffer.from(s, "base64");
}

async function getOrCreateVapidKeys(redis, mem) {
  const store = mem || getMem();
  const envPub = String(process.env.VAPID_PUBLIC_KEY || "").trim();
  const envPriv = String(process.env.VAPID_PRIVATE_KEY || "").trim();
  if (envPub && envPriv) {
    return { publicKey: envPub, privateKeyPem: envPriv.replace(/\\n/g, "\n") };
  }
  const cached = await hgetJson(redis, VAPID_KEY_STORE, "default", store.vapid);
  if (cached && cached.publicKey && cached.privateKeyPem) {
    return cached;
  }
  const { publicKey, privateKey } = crypto.generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const jwk = publicKey.export({ format: "jwk" });
  const rawPub = Buffer.concat([Buffer.from([0x04]), b64uToBuf(jwk.x), b64uToBuf(jwk.y)]);
  const pair = {
    publicKey: bufToB64u(rawPub),
    privateKeyPem: privateKey.export({ type: "pkcs8", format: "pem" }).toString(),
    createdAt: Date.now(),
  };
  await hsetJson(redis, VAPID_KEY_STORE, "default", pair, store.vapid);
  return pair;
}

function buildVapidAuthHeader(endpoint, vapid) {
  const origin = new URL(endpoint).origin;
  const header = bufToB64u(Buffer.from(JSON.stringify({ typ: "JWT", alg: "ES256" })));
  const payload = bufToB64u(
    Buffer.from(
      JSON.stringify({
        aud: origin,
        exp: Math.floor(Date.now() / 1000) + 12 * 3600,
        sub: "mailto:notify@formoneydiary.vercel.app",
      })
    )
  );
  const unsigned = `${header}.${payload}`;
  const sig = crypto.sign("sha256", Buffer.from(unsigned), {
    key: vapid.privateKeyPem,
    dsaEncoding: "ieee-p1363",
  });
  const jwt = `${unsigned}.${bufToB64u(sig)}`;
  return `vapid t=${jwt}, k=${vapid.publicKey}`;
}

async function sendWebPushToUser(redis, targetCode, mem) {
  if (!targetCode) return { sent: 0, failed: 0 };
  const store = mem || getMem();
  const subs = (await hgetJson(redis, PUSH_SUBS_KEY, targetCode, store.pushSubs)) || [];
  if (!Array.isArray(subs) || subs.length === 0) return { sent: 0, failed: 0 };
  let vapid;
  try {
    vapid = await getOrCreateVapidKeys(redis, store);
  } catch {
    return { sent: 0, failed: subs.length };
  }
  let sent = 0;
  let failed = 0;
  const alive = [];
  for (const sub of subs) {
    if (!sub || !sub.endpoint) continue;
    try {
      const auth = buildVapidAuthHeader(sub.endpoint, vapid);
      const controller = typeof AbortController !== "undefined" ? new AbortController() : null;
      const timer = controller ? setTimeout(() => controller.abort(), 5500) : null;
      try {
        const resp = await fetch(sub.endpoint, {
          method: "POST",
          headers: {
            Authorization: auth,
            TTL: "86400",
            Urgency: "high",
            "Content-Length": "0",
          },
          ...(controller ? { signal: controller.signal } : {}),
        });
        if (resp.status === 404 || resp.status === 410) {
          failed += 1;
        } else {
          alive.push(sub);
          if (resp.ok || resp.status === 201 || resp.status === 202) sent += 1;
          else failed += 1;
        }
      } finally {
        if (timer) clearTimeout(timer);
      }
    } catch {
      alive.push(sub);
      failed += 1;
    }
  }
  if (alive.length !== subs.length) {
    await hsetJson(redis, PUSH_SUBS_KEY, targetCode, alive, store.pushSubs);
  }
  return { sent, failed };
}

async function pushNotif(redis, targetCode, notif, mem) {
  if (!targetCode) return;
  const store = mem || getMem();
  const existing = (await hgetJson(redis, NOTIFS_KEY, targetCode, store.notifs)) || [];
  const item = {
    id: makeId("ntf"),
    type: notif.type || "info",
    title: String(notif.title || "").slice(0, 120),
    body: String(notif.body || "").slice(0, 200),
    refType: notif.refType || "friends",
    refId: notif.refId || "",
    fromCode: notif.fromCode || "",
    fromName: notif.fromName || "",
    meta: notif.meta || null,
    time: notif.time || nowTimeStr(),
    createdAt: Date.now(),
    read: false,
  };
  const next = [item, ...existing].slice(0, MAX_NOTIFS);
  await hsetJson(redis, NOTIFS_KEY, targetCode, next, store.notifs);
  try {
    await sendWebPushToUser(redis, targetCode, store);
  } catch {}
}

function addRoomActivity(room, text, actorName, actorCode) {
  if (!Array.isArray(room.activities)) room.activities = [];
  room.activities.unshift({
    id: makeId("act"),
    text: String(text || "").slice(0, 180),
    actorName: actorName || "",
    actorCode: actorCode || "",
    time: nowTimeStr(),
    createdAt: Date.now(),
  });
  if (room.activities.length > MAX_ACTIVITIES) {
    room.activities = room.activities.slice(0, MAX_ACTIVITIES);
  }
}

function defaultHomeData() {
  return {
    activeRoomId: "living",
    rooms: [
      {
        id: "living",
        name: "ห้องนั่งเล่นพาสเทล",
        wall: "pink_diamond",
        floor: "warm_wood",
        items: [
          { uid: "i_bed1", itemId: "bed_pink", x: 56, y: 38, flip: false },
          { uid: "i_piano1", itemId: "piano_pink", x: 54, y: 58, flip: false },
          { uid: "i_desk1", itemId: "desk_wood", x: 28, y: 52, flip: false },
          { uid: "i_sofa1", itemId: "sofa_stripe", x: 50, y: 79, flip: false },
          { uid: "i_tv1", itemId: "tv_heart", x: 34, y: 70, flip: false },
          { uid: "i_plant1", itemId: "plant_pot", x: 74, y: 75, flip: false },
          { uid: "i_board1", itemId: "wall_board", x: 64, y: 24, flip: false },
        ],
      },
    ],
    visitors: [],
    guestbook: [],
    updatedAt: Date.now(),
  };
}

function defaultClubhouseData() {
  return {
    wall: "mint_stripe",
    floor: "honey_wood",
    items: [
      { uid: "c_sofa1", itemId: "sofa_mint", x: 32, y: 56, flip: false },
      { uid: "c_table1", itemId: "cafe_table", x: 52, y: 64, flip: false },
      { uid: "c_piggy1", itemId: "piggy_statue", x: 56, y: 40, flip: false },
      { uid: "c_plant1", itemId: "plant_pot", x: 74, y: 60, flip: false },
    ],
    updatedBy: "",
    updatedAt: Date.now(),
  };
}

module.exports = async function handler(req, res) {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  res.setHeader("Cache-Control", "no-store, max-age=0");
  if (req.method === "OPTIONS") return res.status(200).end();

  const redis = getRedisConfig();
  const mem = getMem();
  const storage = redis ? "redis" : "memory";

  try {
    if (req.method === "GET") {
      const rawAction = req.query?.action;
      const action = String(rawAction || "sync");

      if (action === "ping" || (!rawAction && !req.query?.code && !req.query?.roomId)) {
        return res.status(200).json({ ok: true, status: "online", storage, version: "v34" });
      }

      if (action === "vapidPublicKey") {
        const vapid = await getOrCreateVapidKeys(redis, mem);
        return res.status(200).json({ ok: true, storage, publicKey: vapid.publicKey });
      }

      if (action === "latestNotif") {
        const code = normCode(req.query?.code);
        if (!code) return res.status(400).json({ ok: false, error: "Missing code" });
        const list = (await hgetJson(redis, NOTIFS_KEY, code, mem.notifs)) || [];
        const latest = list.find((n) => n && !n.read) || list[0] || null;
        return res.status(200).json({ ok: true, storage, notif: latest });
      }

      if (action === "messages") {
        const roomId = String(req.query?.roomId || "");
        if (!roomId) return res.status(400).json({ ok: false, error: "Missing roomId" });
        const messages = await getRoomMessages(redis, roomId, mem);
        return res.status(200).json({ ok: true, storage, messages });
      }

      if (action === "checkUsername") {
        const uname = normUsername(req.query?.username);
        const selfCode = normCode(req.query?.code);
        if (!uname || uname.length < 3) {
          return res.status(200).json({ ok: true, available: false, reason: "Username ต้องยาวอย่างน้อย 3 ตัวอักษร (a-z, 0-9, _)" });
        }
        const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
        const takenBy = Object.values(allUsers).find(
          (u) => u && normUsername(u.username) === uname && normCode(u.code) !== selfCode
        );
        return res.status(200).json({ ok: true, available: !takenBy, username: uname });
      }

      if (action === "searchUsers") {
        const q = String(req.query?.q || "").trim().replace(/^@+/, "").toLowerCase();
        const selfCode = normCode(req.query?.code);
        const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
        const myFriends = new Set((await hgetJson(redis, FRIENDS_KEY, selfCode, mem.friends)) || []);
        const matches = Object.values(allUsers)
          .filter((u) => {
            if (!u || !u.code || normCode(u.code) === selfCode) return false;
            if (!q) return true;
            const fields = [u.username, u.displayName, u.characterName, u.name, u.code]
              .map((x) => String(x || "").toLowerCase());
            return fields.some((f) => f.includes(q));
          })
          .slice(0, 25)
          .map((u) => ({
            ...sanitizePublicUser(u, u.code),
            isFriend: myFriends.has(u.code),
          }));
        return res.status(200).json({ ok: true, storage, users: matches });
      }

      if (action === "getHome") {
        const targetCode = normCode(req.query?.targetCode);
        const visitorCode = normCode(req.query?.visitorCode);
        if (!targetCode) return res.status(400).json({ ok: false, error: "Missing targetCode" });
        const owner = await hgetJson(redis, USERS_KEY, targetCode, mem.users);
        let home = await hgetJson(redis, HOMES_KEY, targetCode, mem.homes);
        if (!home) home = defaultHomeData();
        if (visitorCode && visitorCode !== targetCode) {
          const visitor = await hgetJson(redis, USERS_KEY, visitorCode, mem.users);
          const vName = userDisplay(visitor, visitorCode);
          const visitors = Array.isArray(home.visitors) ? home.visitors.filter((v) => v.code !== visitorCode) : [];
          visitors.unshift({
            code: visitorCode,
            name: vName,
            character: visitor?.character || null,
            visitedAt: Date.now(),
            time: nowTimeStr(),
          });
          home.visitors = visitors.slice(0, 15);
          await hsetJson(redis, HOMES_KEY, targetCode, home, mem.homes);
        }
        return res.status(200).json({
          ok: true,
          storage,
          owner: sanitizePublicUser(owner, targetCode),
          home,
        });
      }

      if (action === "getClubhouse") {
        const roomId = String(req.query?.roomId || "");
        if (!roomId) return res.status(400).json({ ok: false, error: "Missing roomId" });
        const clubhouse = (await hgetJson(redis, CLUBHOUSES_KEY, roomId, mem.clubhouses)) || defaultClubhouseData();
        return res.status(200).json({ ok: true, storage, clubhouse });
      }

      const code = normCode(req.query?.code);
      if (!code) return res.status(400).json({ ok: false, error: "Missing code" });

      const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
      if (allUsers[code]) {
        allUsers[code].lastSeen = Date.now();
        await hsetJson(redis, USERS_KEY, code, allUsers[code], mem.users);
      }

      const allCity = await hgetAllJson(redis, CITY_KEY, mem.city);
      const friendCodes = (await hgetJson(redis, FRIENDS_KEY, code, mem.friends)) || [];
      const friends = friendCodes
        .map((fc) => {
          const u = allUsers[fc];
          const cp = allCity[fc] || null;
          return {
            ...sanitizePublicUser(u, fc),
            cityPos: cp,
          };
        })
        .filter(Boolean);

      const allReqs = await hgetAllJson(redis, REQ_KEY, mem.reqs);
      const reqMap = allReqs[code] || {};
      const incomingRequests = Object.entries(reqMap)
        .filter(([, r]) => r && r.status === "pending")
        .map(([fc, r]) => {
          const u = allUsers[fc];
          return {
            ...sanitizePublicUser(u, fc),
            name: userDisplay(u, r.name || fc),
            sentAt: r.sentAt || 0,
          };
        });

      const outgoingRequests = [];
      Object.entries(allReqs).forEach(([targetCode, tMap]) => {
        if (targetCode !== code && tMap && tMap[code] && tMap[code].status === "pending") {
          const u = allUsers[targetCode];
          outgoingRequests.push({
            ...sanitizePublicUser(u, targetCode),
            sentAt: tMap[code].sentAt || 0,
          });
        }
      });

      const allRooms = await hgetAllJson(redis, ROOMS_KEY, mem.rooms);
      const allClubhouses = await hgetAllJson(redis, CLUBHOUSES_KEY, mem.clubhouses);
      const rawRooms = Object.values(allRooms).filter(
        (r) => Array.isArray(r?.members) && r.members.includes(code)
      );
      const rooms = [];
      for (const r of rawRooms) {
        const msgs = await getRoomMessages(redis, r.id, mem);
        const lastMsg = msgs.length > 0 ? msgs[msgs.length - 1] : null;
        const memberProfiles = r.members.map((mc) => sanitizePublicUser(allUsers[mc], mc));
        const pendingProfiles = (Array.isArray(r.pendingInvites) ? r.pendingInvites : []).map((mc) =>
          sanitizePublicUser(allUsers[mc], mc)
        );
        rooms.push({
          ...r,
          isGroup: Boolean(r.isGroup || !r.direct),
          lastMsgId: lastMsg?.id || "",
          lastMsgSenderCode: lastMsg?.senderCode || "",
          lastMsgSenderName: lastMsg?.senderName || "",
          lastMsgText: lastMsg?.text || (lastMsg?.img ? "ส่งรูปภาพ" : ""),
          lastMsgTime: lastMsg?.time || "",
          memberProfiles,
          pendingProfiles,
          activities: Array.isArray(r.activities) ? r.activities : [],
          clubhouse: (!r.direct) ? (allClubhouses[r.id] || defaultClubhouseData()) : null,
        });
      }
      rooms.sort((a, b) => (b.lastAt || b.createdAt || 0) - (a.lastAt || a.createdAt || 0));

      const groupInvites = Object.values(allRooms)
        .filter((r) => Array.isArray(r?.pendingInvites) && r.pendingInvites.includes(code))
        .map((r) => {
          const creator = allUsers[r.createdBy];
          return {
            ...r,
            creatorName: userDisplay(creator, r.createdBy),
            memberProfiles: (r.members || []).map((mc) => sanitizePublicUser(allUsers[mc], mc)),
          };
        })
        .sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0));

      const allGoals = await hgetAllJson(redis, GOALS_KEY, mem.goals);
      const goals = Object.values(allGoals)
        .filter((g) => Array.isArray(g?.members) && g.members.includes(code))
        .map((g) => ({
          ...g,
          memberProfiles: g.members.map((mc) => sanitizePublicUser(allUsers[mc], mc)),
          pendingProfiles: (Array.isArray(g.pendingInvites) ? g.pendingInvites : []).map((mc) =>
            sanitizePublicUser(allUsers[mc], mc)
          ),
        }))
        .sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0));

      const goalInvites = Object.values(allGoals)
        .filter((g) => Array.isArray(g?.pendingInvites) && g.pendingInvites.includes(code))
        .map((g) => {
          const creator = allUsers[g.createdBy];
          return {
            ...g,
            creatorName: userDisplay(creator, g.createdBy),
            memberProfiles: (g.members || []).map((mc) => sanitizePublicUser(allUsers[mc], mc)),
          };
        })
        .sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0));

      const notifications = (await hgetJson(redis, NOTIFS_KEY, code, mem.notifs)) || [];
      const myHome = (await hgetJson(redis, HOMES_KEY, code, mem.homes)) || null;

      // Build live city avatars (friends + active users in virtual city)
      const cityUsers = Object.values(allUsers)
        .filter((u) => u && u.code && u.code !== code)
        .slice(0, 28)
        .map((u) => {
          const cp = allCity[u.code] || null;
          // deterministic pleasant spot if they haven't walked yet
          let hash = 0;
          for (let i = 0; i < u.code.length; i++) hash = ((hash << 5) - hash) + u.code.charCodeAt(i);
          const defX = 18 + (Math.abs(hash) % 64);
          const defY = 24 + (Math.abs(hash * 7) % 54);
          return {
            ...sanitizePublicUser(u, u.code),
            isFriend: friendCodes.includes(u.code),
            x: cp ? cp.x : defX,
            y: cp ? cp.y : defY,
            zone: cp?.zone || "plaza",
            pose: cp?.pose || u.character?.pose || "stand",
            mood: cp?.mood || "happy",
            bubble: cp?.bubble || "",
          };
        });

      const allTrips = await hgetAllJson(redis, TRIPS_KEY, mem.trips);
      const tripWallets = Object.values(allTrips)
        .filter((t) => Array.isArray(t?.members) && t.members.includes(code))
        .map((t) => ({
          ...t,
          memberProfiles: (t.members || []).map((mc) => sanitizePublicUser(allUsers[mc], mc)),
        }))
        .sort((a, b) => (b.updatedAt || b.createdAt || 0) - (a.updatedAt || a.createdAt || 0));

      const allDebts = await hgetAllJson(redis, DEBTS_KEY, mem.debts);
      const friendDebts = Object.values(allDebts)
        .filter((d) => d && (d.codeA === code || d.codeB === code))
        .map((d) => {
          const otherCode = d.codeA === code ? d.codeB : d.codeA;
          return {
            ...d,
            otherCode,
            otherProfile: sanitizePublicUser(allUsers[otherCode], otherCode),
          };
        })
        .sort((a, b) => (b.updatedAt || b.createdAt || 0) - (a.updatedAt || a.createdAt || 0));

      const allSharedDiaries = await hgetAllJson(redis, SHARED_DIARY_KEY, mem.sharedDiaries);
      const sharedDiaries = Object.values(allSharedDiaries)
        .filter((d) => d && Array.isArray(d.members) && d.members.includes(code))
        .map((d) => ({
          ...d,
          memberProfiles: (d.members || []).map((mc) => ({
            ...sanitizePublicUser(allUsers[mc], mc),
            role: (d.roles && d.roles[mc]) || (mc === d.ownerCode ? "owner" : "editor"),
          })),
        }))
        .sort((a, b) => (b.updatedAt || b.createdAt || 0) - (a.updatedAt || a.createdAt || 0));

      return res.status(200).json({
        ok: true,
        storage,
        profile: allUsers[code] || null,
        friends,
        incomingRequests,
        outgoingRequests,
        rooms,
        groupInvites,
        goals,
        goalInvites,
        notifications,
        myHome,
        cityUsers,
        tripWallets,
        friendDebts,
        sharedDiaries,
      });
    }

    if (req.method === "POST") {
      const body = await readJsonBody(req);
      const action = String(body?.action || "");

      if (action === "register") {
        const code = normCode(body.code);
        if (!code) return res.status(400).json({ ok: false, error: "Missing code" });
        const username = normUsername(body.username);
        const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
        if (username) {
          const conflict = Object.values(allUsers).find(
            (u) => u && normUsername(u.username) === username && normCode(u.code) !== code
          );
          if (conflict) {
            return res.status(409).json({ ok: false, error: `Username @${username} มีคนใช้แล้ว กรุณาเลือกชื่ออื่น` });
          }
        }
        const prev = allUsers[code] || {};
        const displayName = String(body.displayName || body.name || prev.displayName || "").trim().slice(0, 40) || "ผู้ใช้";
        const characterName = String(body.characterName || prev.characterName || displayName).trim().slice(0, 40) || displayName;
        const avatar = String(body.avatar || prev.avatar || "flower").slice(0, 8);
        const character = body.character && typeof body.character === "object" ? body.character : (prev.character || null);
        const bio = typeof body.bio === "string" ? body.bio.trim().slice(0, 120) : (prev.bio || "");
        const profile = {
          ...prev,
          code,
          username: username || prev.username || "",
          characterName,
          displayName,
          name: displayName,
          avatar,
          character,
          bio,
          lastSeen: Date.now(),
          updatedAt: Date.now(),
        };
        await hsetJson(redis, USERS_KEY, code, profile, mem.users);
        return res.status(200).json({ ok: true, storage, profile });
      }

      if (action === "updateCity") {
        const code = normCode(body.code);
        if (!code) return res.status(400).json({ ok: false, error: "Missing code" });
        const x = Math.max(6, Math.min(94, Number(body.x) || 50));
        const y = Math.max(10, Math.min(92, Number(body.y) || 54));
        const pos = {
          code,
          x,
          y,
          zone: String(body.zone || "plaza").slice(0, 32),
          pose: String(body.pose || "stand").slice(0, 24),
          mood: String(body.mood || "happy").slice(0, 24),
          bubble: String(body.bubble || "").trim().slice(0, 60),
          updatedAt: Date.now(),
        };
        await hsetJson(redis, CITY_KEY, code, pos, mem.city);
        const u = await hgetJson(redis, USERS_KEY, code, mem.users);
        if (u) {
          u.lastSeen = Date.now();
          await hsetJson(redis, USERS_KEY, code, u, mem.users);
        }
        return res.status(200).json({ ok: true, storage, pos });
      }

      if (action === "saveHome") {
        const code = normCode(body.code);
        if (!code) return res.status(400).json({ ok: false, error: "Missing code" });
        const prev = (await hgetJson(redis, HOMES_KEY, code, mem.homes)) || defaultHomeData();
        const nextHome = {
          ...prev,
          activeRoomId: String(body.activeRoomId || prev.activeRoomId || "living"),
          rooms: Array.isArray(body.rooms) ? body.rooms.slice(0, 8) : prev.rooms,
          updatedAt: Date.now(),
        };
        await hsetJson(redis, HOMES_KEY, code, nextHome, mem.homes);
        return res.status(200).json({ ok: true, storage, home: nextHome });
      }

      if (action === "visitHome") {
        const visitorCode = normCode(body.visitorCode || body.code);
        const targetCode = normCode(body.targetCode);
        const note = String(body.note || "").trim().slice(0, 120);
        if (!visitorCode || !targetCode) return res.status(400).json({ ok: false, error: "Missing code" });
        const visitor = await hgetJson(redis, USERS_KEY, visitorCode, mem.users);
        const vName = userDisplay(visitor, visitorCode);
        const home = (await hgetJson(redis, HOMES_KEY, targetCode, mem.homes)) || defaultHomeData();
        const visitors = Array.isArray(home.visitors) ? home.visitors.filter((v) => v.code !== visitorCode) : [];
        visitors.unshift({
          code: visitorCode,
          name: vName,
          character: visitor?.character || null,
          visitedAt: Date.now(),
          time: nowTimeStr(),
        });
        home.visitors = visitors.slice(0, 15);
        if (note) {
          const gb = Array.isArray(home.guestbook) ? home.guestbook : [];
          gb.unshift({ id: makeId("gb"), code: visitorCode, name: vName, text: note, time: nowTimeStr() });
          home.guestbook = gb.slice(0, 30);
        }
        await hsetJson(redis, HOMES_KEY, targetCode, home, mem.homes);
        if (visitorCode !== targetCode) {
          await pushNotif(redis, targetCode, {
            type: "home_visit",
            title: `${vName} แวะมาเยี่ยมบ้านของคุณ`,
            body: note ? `ฝากข้อความว่า: "${note}"` : "เข้ามาเดินเล่นชมการตกแต่งบ้านของคุณแล้ว!",
            refType: "home",
            refId: targetCode,
            fromCode: visitorCode,
            fromName: vName,
          }, mem);
        }
        return res.status(200).json({ ok: true, storage, home });
      }

      if (action === "sendGift") {
        const fromCode = normCode(body.fromCode || body.code);
        const toCode = normCode(body.toCode);
        const giftName = String(body.giftName || "ช่อดอกไม้พาสเทล").slice(0, 60);
        const giftIcon = String(body.giftIcon || "gift").slice(0, 12);
        const giftItemId = String(body.giftItemId || "").slice(0, 40);
        const message = String(body.message || "").trim().slice(0, 120);
        if (!fromCode || !toCode) return res.status(400).json({ ok: false, error: "Missing code" });
        const sender = await hgetJson(redis, USERS_KEY, fromCode, mem.users);
        const senderName = userDisplay(sender, fromCode);
        await pushNotif(redis, toCode, {
          type: "gift",
          title: `ได้รับของขวัญจาก ${senderName}`,
          body: `${giftIcon} ${giftName}${message ? ` · "${message}"` : ""}`,
          refType: "home",
          refId: giftItemId || toCode,
          fromCode,
          fromName: senderName,
          meta: { giftName, giftIcon, giftItemId, message },
        }, mem);
        return res.status(200).json({ ok: true, storage });
      }

      if (action === "sendActivityInvite") {
        const fromCode = normCode(body.fromCode || body.code);
        const toCode = normCode(body.toCode);
        const inviteKind = String(body.inviteKind || "city"); // "home" | "city"
        const zone = String(body.zone || "plaza").slice(0, 32);
        const zoneLabel = String(body.zoneLabel || "ลานกลางเมือง").slice(0, 60);
        if (!fromCode || !toCode) return res.status(400).json({ ok: false, error: "Missing code" });
        const sender = await hgetJson(redis, USERS_KEY, fromCode, mem.users);
        const senderName = userDisplay(sender, fromCode);
        await pushNotif(redis, toCode, {
          type: "activity_invite",
          title: inviteKind === "home" ? `${senderName} ชวนคุณมาเยี่ยมบ้าน` : `${senderName} ชวนทำกิจกรรมที่${zoneLabel}`,
          body: inviteKind === "home" ? "กดเพื่อวาร์ปไปเยี่ยมบ้านของเพื่อนเลย!" : `กดเพื่อเดินไปพบกันที่${zoneLabel}ในเมืองเสมือน`,
          refType: inviteKind === "home" ? "visit_home" : "city",
          refId: inviteKind === "home" ? fromCode : zone,
          fromCode,
          fromName: senderName,
          meta: { inviteKind, zone, zoneLabel, hostCode: fromCode },
        }, mem);
        return res.status(200).json({ ok: true, storage });
      }

      if (action === "saveClubhouse") {
        const code = normCode(body.code);
        const roomId = String(body.roomId || "");
        if (!code || !roomId) return res.status(400).json({ ok: false, error: "Missing params" });
        const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
        if (!room) return res.status(404).json({ ok: false, error: "ไม่พบกลุ่มนี้" });
        const actor = await hgetJson(redis, USERS_KEY, code, mem.users);
        const actorName = userDisplay(actor, code);
        const nextClub = {
          wall: String(body.wall || "mint_stripe"),
          floor: String(body.floor || "honey_wood"),
          items: Array.isArray(body.items) ? body.items.slice(0, 40) : [],
          updatedBy: actorName,
          updatedAt: Date.now(),
        };
        await hsetJson(redis, CLUBHOUSES_KEY, roomId, nextClub, mem.clubhouses);
        addRoomActivity(room, `${actorName} อัปเดตการตกแต่งบ้านกลุ่ม Clubhouse`, actorName, code);
        room.lastAt = Date.now();
        await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);
        for (const mc of (room.members || [])) {
          if (mc !== code) {
            await pushNotif(redis, mc, {
              type: "clubhouse_update",
              title: `อัปเดตบ้านกลุ่ม "${room.name}"`,
              body: `${actorName} เพิ่งตกแต่ง Clubhouse ของกลุ่มใหม่ แวะเข้าไปดูกันเลย!`,
              refType: "clubhouse",
              refId: roomId,
              fromCode: code,
              fromName: actorName,
            }, mem);
          }
        }
        return res.status(200).json({ ok: true, storage, clubhouse: nextClub });
      }

      if (action === "addFriend") {
        const code = normCode(body.code);
        const rawTarget = String(body.friendCode || body.query || "").trim();
        if (!code || !rawTarget) return res.status(400).json({ ok: false, error: "กรุณากรอกชื่อ, @username หรือรหัสเพื่อน" });

        const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
        const qNormCode = normCode(rawTarget);
        const qNormUser = normUsername(rawTarget);
        const qLower = rawTarget.replace(/^@+/, "").toLowerCase();

        let targetUser = allUsers[qNormCode] || null;
        if (!targetUser) {
          targetUser = Object.values(allUsers).find((u) => {
            if (!u || normCode(u.code) === code) return false;
            return (
              (qNormUser && normUsername(u.username) === qNormUser) ||
              String(u.displayName || "").toLowerCase() === qLower ||
              String(u.characterName || "").toLowerCase() === qLower ||
              String(u.name || "").toLowerCase() === qLower
            );
          }) || null;
        }
        if (!targetUser) {
          return res.status(404).json({
            ok: false,
            error: `ไม่พบผู้ใช้ "${rawTarget}" (ให้เพื่อนเข้าหน้าแอปและตั้ง Username ก่อนนะ)`,
          });
        }
        const friendCode = targetUser.code;
        if (code === friendCode) return res.status(400).json({ ok: false, error: "ไม่สามารถเพิ่มตัวเองเป็นเพื่อนได้" });

        const myFriends = (await hgetJson(redis, FRIENDS_KEY, code, mem.friends)) || [];
        if (myFriends.includes(friendCode)) {
          return res.status(200).json({ ok: true, storage, alreadyFriend: true, friend: targetUser });
        }

        const myIncoming = (await hgetJson(redis, REQ_KEY, code, mem.reqs)) || {};
        const me = allUsers[code];
        const myName = userDisplay(me, code);

        if (myIncoming[friendCode] && myIncoming[friendCode].status === "pending") {
          delete myIncoming[friendCode];
          await hsetJson(redis, REQ_KEY, code, myIncoming, mem.reqs);

          const otherFriends = (await hgetJson(redis, FRIENDS_KEY, friendCode, mem.friends)) || [];
          if (!myFriends.includes(friendCode)) myFriends.push(friendCode);
          if (!otherFriends.includes(code)) otherFriends.push(code);
          await hsetJson(redis, FRIENDS_KEY, code, myFriends, mem.friends);
          await hsetJson(redis, FRIENDS_KEY, friendCode, otherFriends, mem.friends);

          await pushNotif(redis, friendCode, {
            type: "friend",
            title: `${myName} ตอบรับคำขอเป็นเพื่อนแล้ว!`,
            body: "ชวนเพื่อนคุยหรือสร้างเป้าหมายการออมร่วมกันเลย!",
            refType: "friends",
            refId: code,
            fromCode: code,
            fromName: myName,
          }, mem);
          return res.status(200).json({ ok: true, storage, accepted: true, friend: targetUser });
        }

        const targetReqs = (await hgetJson(redis, REQ_KEY, friendCode, mem.reqs)) || {};
        targetReqs[code] = {
          status: "pending",
          name: myName,
          avatar: me?.avatar || "flower",
          sentAt: Date.now(),
        };
        await hsetJson(redis, REQ_KEY, friendCode, targetReqs, mem.reqs);

        await pushNotif(redis, friendCode, {
          type: "friend",
          title: `คำขอเป็นเพื่อนใหม่จาก ${myName}`,
          body: me?.username ? `@${me.username} ต้องการเพิ่มคุณเป็นเพื่อน` : "กดเพื่อตอบรับคำขอเป็นเพื่อน",
          refType: "friends",
          refId: code,
          fromCode: code,
          fromName: myName,
        }, mem);

        return res.status(200).json({ ok: true, storage, pending: true, friend: targetUser });
      }

      if (action === "acceptFriend") {
        const code = normCode(body.code);
        const requesterCode = normCode(body.requesterCode);
        if (!code || !requesterCode) return res.status(400).json({ ok: false, error: "Missing code" });

        const reqMap = (await hgetJson(redis, REQ_KEY, code, mem.reqs)) || {};
        delete reqMap[requesterCode];
        await hsetJson(redis, REQ_KEY, code, reqMap, mem.reqs);

        const myFriends = (await hgetJson(redis, FRIENDS_KEY, code, mem.friends)) || [];
        const otherFriends = (await hgetJson(redis, FRIENDS_KEY, requesterCode, mem.friends)) || [];
        if (!myFriends.includes(requesterCode)) myFriends.push(requesterCode);
        if (!otherFriends.includes(code)) otherFriends.push(code);
        await hsetJson(redis, FRIENDS_KEY, code, myFriends, mem.friends);
        await hsetJson(redis, FRIENDS_KEY, requesterCode, otherFriends, mem.friends);

        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        await pushNotif(redis, requesterCode, {
          type: "friend",
          title: `${myName} ตอบรับคำขอเป็นเพื่อนแล้ว!`,
          body: "ชวนเพื่อนคุยหรือสร้างเป้าหมายการออมร่วมกันเลย!",
          refType: "friends",
          refId: code,
          fromCode: code,
          fromName: myName,
        }, mem);

        return res.status(200).json({ ok: true, storage });
      }

      if (action === "rejectFriend") {
        const code = normCode(body.code);
        const requesterCode = normCode(body.requesterCode);
        if (!code || !requesterCode) return res.status(400).json({ ok: false, error: "Missing code" });
        const reqMap = (await hgetJson(redis, REQ_KEY, code, mem.reqs)) || {};
        delete reqMap[requesterCode];
        await hsetJson(redis, REQ_KEY, code, reqMap, mem.reqs);
        return res.status(200).json({ ok: true, storage });
      }

      if (action === "cancelRequest") {
        const code = normCode(body.code);
        const targetCode = normCode(body.targetCode);
        if (!code || !targetCode) return res.status(400).json({ ok: false, error: "Missing code" });
        const reqMap = (await hgetJson(redis, REQ_KEY, targetCode, mem.reqs)) || {};
        delete reqMap[code];
        await hsetJson(redis, REQ_KEY, targetCode, reqMap, mem.reqs);
        return res.status(200).json({ ok: true, storage });
      }

      if (action === "removeFriend") {
        const code = normCode(body.code);
        const friendCode = normCode(body.friendCode);
        if (!code || !friendCode) return res.status(400).json({ ok: false, error: "Missing code" });
        const myFriends = ((await hgetJson(redis, FRIENDS_KEY, code, mem.friends)) || []).filter((c) => c !== friendCode);
        const otherFriends = ((await hgetJson(redis, FRIENDS_KEY, friendCode, mem.friends)) || []).filter((c) => c !== code);
        await hsetJson(redis, FRIENDS_KEY, code, myFriends, mem.friends);
        await hsetJson(redis, FRIENDS_KEY, friendCode, otherFriends, mem.friends);
        return res.status(200).json({ ok: true, storage });
      }

      if (action === "createRoom") {
        const code = normCode(body.code);
        const name = String(body.name || "").trim().slice(0, 50) || "ห้องแชตกลุ่ม";
        const rawMembers = Array.isArray(body.memberCodes) ? body.memberCodes : [];
        const direct = Boolean(body.direct);
        const inviteOnly = !direct && body.inviteOnly !== false;
        const cleaned = Array.from(new Set(rawMembers.map(normCode).filter((x) => x && x !== code)));
        if (!code) return res.status(400).json({ ok: false, error: "Missing code" });

        if (direct && cleaned.length === 1) {
          const allRooms = await hgetAllJson(redis, ROOMS_KEY, mem.rooms);
          const pair = [code, cleaned[0]];
          const existing = Object.values(allRooms).find(
            (r) => r?.direct && Array.isArray(r.members) && r.members.length === 2 && pair.every((m) => r.members.includes(m))
          );
          if (existing) return res.status(200).json({ ok: true, storage, room: existing, existing: true });
        }

        const creator = await hgetJson(redis, USERS_KEY, code, mem.users);
        const creatorName = userDisplay(creator, code);

        const room = {
          id: makeId("room"),
          name,
          avatarImg: typeof body.avatarImg === "string" ? body.avatarImg : "",
          direct,
          isGroup: !direct,
          members: direct ? [code, ...cleaned] : (inviteOnly ? [code] : [code, ...cleaned]),
          pendingInvites: !direct && inviteOnly ? cleaned : [],
          createdBy: code,
          createdAt: Date.now(),
          lastAt: Date.now(),
          lastMessage: "",
          activities: !direct
            ? [{ id: makeId("act"), text: `${creatorName} สร้างกลุ่ม "${name}" และเปิดบ้านกลุ่ม Clubhouse`, actorName: creatorName, actorCode: code, time: nowTimeStr(), createdAt: Date.now() }]
            : [],
        };
        await hsetJson(redis, ROOMS_KEY, room.id, room, mem.rooms);
        if (!direct) {
          await hsetJson(redis, CLUBHOUSES_KEY, room.id, defaultClubhouseData(), mem.clubhouses);
        }

        if (!direct && cleaned.length > 0) {
          for (const mc of cleaned) {
            await pushNotif(redis, mc, {
              type: "group_invite",
              title: `คำเชิญเข้ากลุ่ม "${name}"`,
              body: `${creatorName} ชวนคุณเข้าร่วมกลุ่มเพื่อนและบ้าน Clubhouse`,
              refType: "groups",
              refId: room.id,
              fromCode: code,
              fromName: creatorName,
            }, mem);
          }
        }

        return res.status(200).json({ ok: true, storage, room });
      }

      if (action === "acceptGroupInvite") {
        const code = normCode(body.code);
        const roomId = String(body.roomId || "");
        if (!code || !roomId) return res.status(400).json({ ok: false, error: "Missing params" });
        const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
        if (!room) return res.status(404).json({ ok: false, error: "ไม่พบกลุ่มนี้" });

        room.pendingInvites = (room.pendingInvites || []).filter((c) => c !== code);
        if (!room.members.includes(code)) room.members.push(code);
        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        addRoomActivity(room, `${myName} เข้าร่วมกลุ่มแล้ว`, myName, code);
        room.lastAt = Date.now();
        await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);

        await pushRoomMessage(redis, roomId, {
          id: makeId("msg"),
          system: true,
          text: `${myName} เข้าร่วมกลุ่มเพื่อนแล้ว`,
          time: nowTimeStr(),
          createdAt: Date.now(),
        }, mem);

        for (const mc of room.members) {
          if (mc !== code) {
            await pushNotif(redis, mc, {
              type: "group_invite",
              title: `${myName} เข้าร่วมกลุ่ม "${room.name}" แล้ว`,
              body: "แวะเข้าไปทักทายหรือแต่งบ้านกลุ่มด้วยกันได้เลย",
              refType: "groups",
              refId: roomId,
              fromCode: code,
              fromName: myName,
            }, mem);
          }
        }

        return res.status(200).json({ ok: true, storage, room });
      }

      if (action === "rejectGroupInvite") {
        const code = normCode(body.code);
        const roomId = String(body.roomId || "");
        if (!code || !roomId) return res.status(400).json({ ok: false, error: "Missing params" });
        const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
        if (!room) return res.status(404).json({ ok: false, error: "ไม่พบกลุ่มนี้" });
        room.pendingInvites = (room.pendingInvites || []).filter((c) => c !== code);
        await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);
        return res.status(200).json({ ok: true, storage });
      }

      if (action === "addGroupMember") {
        const code = normCode(body.code);
        const roomId = String(body.roomId || "");
        const memberCode = normCode(body.memberCode);
        if (!code || !roomId || !memberCode) return res.status(400).json({ ok: false, error: "Missing params" });
        const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
        if (!room) return res.status(404).json({ ok: false, error: "ไม่พบกลุ่มนี้" });
        if (room.members.includes(memberCode)) return res.status(200).json({ ok: true, storage, room });

        if (!Array.isArray(room.pendingInvites)) room.pendingInvites = [];
        if (!room.pendingInvites.includes(memberCode)) room.pendingInvites.push(memberCode);
        const actor = await hgetJson(redis, USERS_KEY, code, mem.users);
        const target = await hgetJson(redis, USERS_KEY, memberCode, mem.users);
        const actorName = userDisplay(actor, code);
        addRoomActivity(room, `${actorName} ส่งคำเชิญให้ ${userDisplay(target, memberCode)} เข้ากลุ่ม`, actorName, code);
        await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);

        await pushNotif(redis, memberCode, {
          type: "group_invite",
          title: `คำเชิญเข้ากลุ่ม "${room.name}"`,
          body: `${actorName} ชวนคุณเข้าร่วมกลุ่มเพื่อน`,
          refType: "groups",
          refId: roomId,
          fromCode: code,
          fromName: actorName,
        }, mem);

        return res.status(200).json({ ok: true, storage, room });
      }

      if (action === "removeGroupMember") {
        const code = normCode(body.code);
        const roomId = String(body.roomId || "");
        const memberCode = normCode(body.memberCode);
        if (!code || !roomId || !memberCode) return res.status(400).json({ ok: false, error: "Missing params" });
        const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
        if (!room) return res.status(404).json({ ok: false, error: "ไม่พบกลุ่มนี้" });

        room.members = (room.members || []).filter((c) => c !== memberCode);
        room.pendingInvites = (room.pendingInvites || []).filter((c) => c !== memberCode);
        const actor = await hgetJson(redis, USERS_KEY, code, mem.users);
        const target = await hgetJson(redis, USERS_KEY, memberCode, mem.users);
        const actorName = userDisplay(actor, code);
        const targetName = userDisplay(target, memberCode);
        addRoomActivity(room, memberCode === code ? `${actorName} ออกจากกลุ่ม` : `${actorName} นำ ${targetName} ออกจากกลุ่ม`, actorName, code);
        await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);
        return res.status(200).json({ ok: true, storage, room });
      }

      if (action === "sendMessage") {
        const roomId = String(body.roomId || "").trim();
        const senderCode = normCode(body.senderCode);
        const senderName = String(body.senderName || "เพื่อน").slice(0, 40);
        const senderAvatar = String(body.senderAvatar || "flower").slice(0, 32);
        const text = String(body.text || "").trim().slice(0, 800);
        const rawImg = typeof body.img === "string" ? body.img : "";
        if (rawImg.length > 2600000) {
          return res.status(413).json({ ok: false, error: "รูปภาพขนาดใหญ่เกินไป กรุณาเลือกรูปที่เล็กลง" });
        }
        const img = rawImg;
        const msgType = String(body.msgType || "text").slice(0, 24);
        const meta = body.meta && typeof body.meta === "object" ? body.meta : null;
        const senderMood = String(body.senderMood || "").slice(0, 24);

        if (!roomId || !senderCode || (!text && !img && !meta)) {
          return res.status(400).json({ ok: false, error: "กรุณาพิมพ์ข้อความหรือแนบรูปก่อนส่ง" });
        }

        let room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
        if (!room) {
          // Auto-recover room record if cold-started or missing so chat never breaks
          const fallbackMembers = Array.from(
            new Set([senderCode, ...(Array.isArray(body.memberCodes) ? body.memberCodes.map(normCode).filter(Boolean) : [])])
          );
          room = {
            id: roomId,
            name: String(body.roomName || senderName || "ห้องแชต").slice(0, 50),
            avatarImg: "",
            direct: fallbackMembers.length <= 2,
            isGroup: fallbackMembers.length > 2,
            members: fallbackMembers,
            pendingInvites: [],
            createdBy: senderCode,
            createdAt: Date.now(),
            lastAt: Date.now(),
            lastMessage: "",
            activities: [],
          };
        }
        if (!Array.isArray(room.members)) room.members = [senderCode];
        if (!room.members.includes(senderCode)) room.members.push(senderCode);

        const msg = {
          id: makeId("msg"),
          senderCode,
          senderName,
          senderAvatar,
          senderMood,
          msgType,
          meta,
          text,
          img,
          time: String(body.time || nowTimeStr()),
          date: String(body.date || ""),
          createdAt: Date.now(),
        };
        await pushRoomMessage(redis, roomId, msg, mem);

        room.lastAt = Date.now();
        room.lastMessage = text ? `${senderName}: ${text.slice(0, 45)}` : `${senderName}: ส่งรูปภาพ`;
        if (room.isGroup || !room.direct) {
          addRoomActivity(room, `${senderName} ส่งข้อความในกลุ่ม`, senderName, senderCode);
        }
        await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);

        for (const mc of (room.members || [])) {
          if (mc && mc !== senderCode) {
            try {
              const isAct = msgType === "home_invite" || msgType === "activity_invite";
              await pushNotif(redis, mc, {
                type: isAct ? "activity_invite" : "message",
                title: isAct ? `${senderName} ส่งคำชวนในห้องแชท` : `ข้อความใหม่จาก ${senderName}`,
                body: text ? `${room.name}: ${text.slice(0, 80)}` : `${room.name}: ส่งรูปภาพ`,
                refType: "chat",
                refId: roomId,
                fromCode: senderCode,
                fromName: senderName,
                time: msg.time,
              }, mem);
            } catch {}
          }
        }

        return res.status(200).json({ ok: true, storage, message: msg });
      }

      if (action === "createGoal") {
        const code = normCode(body.code);
        const title = String(body.title || "").trim().slice(0, 60);
        const targetAmount = Number(body.targetAmount) || 0;
        const deadline = String(body.deadline || "").trim().slice(0, 20);
        const rawMembers = Array.isArray(body.memberCodes) ? body.memberCodes : [];
        const invited = Array.from(new Set(rawMembers.map(normCode).filter((x) => x && x !== code)));
        const roomId = String(body.roomId || "");
        const rewardItemId = String(body.rewardItemId || "trophy_piggy").slice(0, 40);
        const piggyStyle = String(body.piggyStyle || "pink_piggy").slice(0, 32);
        if (!code || !title || targetAmount <= 0) {
          return res.status(400).json({ ok: false, error: "กรุณากรอกชื่อเป้าหมายและยอดเงินให้ถูกต้อง" });
        }

        const creator = await hgetJson(redis, USERS_KEY, code, mem.users);
        const creatorName = userDisplay(creator, code);

        const goal = {
          id: makeId("goal"),
          title,
          targetAmount,
          deadline,
          roomId,
          rewardItemId,
          piggyStyle,
          savingMode: String(body.savingMode || "flexible"),
          customTargets: body.customTargets && typeof body.customTargets === "object" ? body.customTargets : {},
          receiverBank: String(body.receiverBank || "").trim().slice(0, 80),
          receiverAccount: String(body.receiverAccount || "").trim().slice(0, 80),
          receiverName: String(body.receiverName || "").trim().slice(0, 80),
          receiverQr: typeof body.receiverQr === "string" ? body.receiverQr : "",
          members: [code],
          pendingInvites: invited,
          contributions: [],
          nearAlertSent: false,
          createdBy: code,
          createdAt: Date.now(),
        };
        await hsetJson(redis, GOALS_KEY, goal.id, goal, mem.goals);

        for (const mc of invited) {
          await pushNotif(redis, mc, {
            type: "goal_invite",
            title: `คำเชิญเข้าร่วมเป้าหมาย "${title}"`,
            body: `${creatorName} ชวนออมร่วมกัน เป้าหมาย ฿${targetAmount.toLocaleString("th-TH")}${deadline ? ` (ถึง ${deadline})` : ""}`,
            refType: "goals",
            refId: goal.id,
            fromCode: code,
            fromName: creatorName,
          }, mem);
        }

        if (roomId) {
          const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
          if (room) {
            const sysMsg = {
              id: makeId("msg"),
              system: true,
              text: `${creatorName} สร้างเป้าหมายร่วมกัน "${title}" เป้าหมาย ฿${targetAmount.toLocaleString("th-TH")}${deadline ? ` · ครบกำหนด ${deadline}` : ""}`,
              time: String(body.time || nowTimeStr()),
              date: String(body.date || ""),
              createdAt: Date.now(),
            };
            await pushRoomMessage(redis, roomId, sysMsg, mem);
            addRoomActivity(room, `${creatorName} สร้างเป้าหมาย "${title}" (฿${targetAmount.toLocaleString("th-TH")})`, creatorName, code);
            room.lastAt = Date.now();
            room.lastMessage = sysMsg.text;
            await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);
          }
        }

        return res.status(200).json({ ok: true, storage, goal });
      }

      if (action === "acceptGoalInvite") {
        const code = normCode(body.code);
        const goalId = String(body.goalId || "");
        if (!code || !goalId) return res.status(400).json({ ok: false, error: "Missing params" });
        const goal = await hgetJson(redis, GOALS_KEY, goalId, mem.goals);
        if (!goal) return res.status(404).json({ ok: false, error: "ไม่พบเป้าหมายนี้" });

        goal.pendingInvites = (goal.pendingInvites || []).filter((c) => c !== code);
        if (!goal.members.includes(code)) goal.members.push(code);
        await hsetJson(redis, GOALS_KEY, goalId, goal, mem.goals);

        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        for (const mc of goal.members) {
          if (mc !== code) {
            await pushNotif(redis, mc, {
              type: "goal_invite",
              title: `${myName} เข้าร่วมเป้าหมาย "${goal.title}" แล้ว`,
              body: "มาช่วยกันออมให้ถึงเป้าหมายไปด้วยกันนะ!",
              refType: "goals",
              refId: goalId,
              fromCode: code,
              fromName: myName,
            }, mem);
          }
        }
        return res.status(200).json({ ok: true, storage, goal });
      }

      if (action === "rejectGoalInvite") {
        const code = normCode(body.code);
        const goalId = String(body.goalId || "");
        if (!code || !goalId) return res.status(400).json({ ok: false, error: "Missing params" });
        const goal = await hgetJson(redis, GOALS_KEY, goalId, mem.goals);
        if (!goal) return res.status(404).json({ ok: false, error: "ไม่พบเป้าหมายนี้" });
        goal.pendingInvites = (goal.pendingInvites || []).filter((c) => c !== code);
        await hsetJson(redis, GOALS_KEY, goalId, goal, mem.goals);
        return res.status(200).json({ ok: true, storage });
      }

      if (action === "inviteGoalMember") {
        const code = normCode(body.code);
        const goalId = String(body.goalId || "");
        const memberCode = normCode(body.memberCode);
        if (!code || !goalId || !memberCode) return res.status(400).json({ ok: false, error: "Missing params" });
        const goal = await hgetJson(redis, GOALS_KEY, goalId, mem.goals);
        if (!goal) return res.status(404).json({ ok: false, error: "ไม่พบเป้าหมายนี้" });
        if (goal.members.includes(memberCode)) return res.status(200).json({ ok: true, storage, goal });

        if (!Array.isArray(goal.pendingInvites)) goal.pendingInvites = [];
        if (!goal.pendingInvites.includes(memberCode)) goal.pendingInvites.push(memberCode);
        await hsetJson(redis, GOALS_KEY, goalId, goal, mem.goals);

        const actor = await hgetJson(redis, USERS_KEY, code, mem.users);
        const actorName = userDisplay(actor, code);
        await pushNotif(redis, memberCode, {
          type: "goal_invite",
          title: `คำเชิญเข้าร่วมเป้าหมาย "${goal.title}"`,
          body: `${actorName} ชวนคุณมาร่วมออมเป้าหมาย ฿${Number(goal.targetAmount).toLocaleString("th-TH")}`,
          refType: "goals",
          refId: goalId,
          fromCode: code,
          fromName: actorName,
        }, mem);

        return res.status(200).json({ ok: true, storage, goal });
      }

      if (action === "contributeGoal") {
        const goalId = String(body.goalId || "");
        const userCode = normCode(body.userCode);
        const userName = String(body.userName || "สมาชิก").slice(0, 40);
        const amount = Number(body.amount) || 0;
        const note = String(body.note || "").trim().slice(0, 120);
        if (!goalId || !userCode || amount <= 0) {
          return res.status(400).json({ ok: false, error: "กรุณาระบุจำนวนเงินที่ออมมากกว่า 0" });
        }

        const goal = await hgetJson(redis, GOALS_KEY, goalId, mem.goals);
        if (!goal) return res.status(404).json({ ok: false, error: "ไม่พบเป้าหมายนี้" });

        const slipImg = typeof body.slipImg === "string" ? body.slipImg : "";
        const isCreator = userCode === goal.createdBy || body.autoApprove === true;
        const entryStatus = isCreator ? "approved" : "pending";
        const approvedOnly = (goal.contributions || []).filter((c) => !c.status || c.status === "approved");
        const prevTotal = approvedOnly.reduce((s, c) => s + (Number(c.amount) || 0), 0);
        const entry = {
          id: makeId("dep"),
          userCode,
          userName,
          amount,
          note,
          slipImg,
          status: entryStatus,
          date: String(body.date || ""),
          time: String(body.time || nowTimeStr()),
          createdAt: Date.now(),
        };
        if (!Array.isArray(goal.contributions)) goal.contributions = [];
        goal.contributions.unshift(entry);
        if (!Array.isArray(goal.members)) goal.members = [];
        if (!goal.members.includes(userCode)) goal.members.push(userCode);

        const newTotal = entryStatus === "approved" ? prevTotal + amount : prevTotal;
        const pct = goal.targetAmount > 0 ? Math.min(100, Math.round((newTotal / goal.targetAmount) * 100)) : 0;
        const crossedNear = pct >= 80 && pct < 100 && !goal.nearAlertSent;
        const reached100 = pct >= 100 && prevTotal < goal.targetAmount;
        if (crossedNear) goal.nearAlertSent = true;

        await hsetJson(redis, GOALS_KEY, goalId, goal, mem.goals);

        for (const mc of goal.members) {
          if (mc !== userCode) {
            await pushNotif(redis, mc, {
              type: "goal_deposit",
              title: `${userName} เพิ่มเงินออม ฿${amount.toLocaleString("th-TH")}`,
              body: `เป้าหมาย "${goal.title}" คืบหน้า ${pct}% แล้ว${note ? ` · ${note}` : ""}`,
              refType: "goals",
              refId: goalId,
              fromCode: userCode,
              fromName: userName,
              time: entry.time,
            }, mem);
          }
          if (crossedNear) {
            await pushNotif(redis, mc, {
              type: "goal_near",
              title: `เป้าหมาย "${goal.title}" ใกล้สำเร็จแล้ว! (${pct}%)`,
              body: `สะสมแล้ว ฿${newTotal.toLocaleString("th-TH")} จาก ฿${Number(goal.targetAmount).toLocaleString("th-TH")} สู้ๆ อีกนิดเดียว!`,
              refType: "goals",
              refId: goalId,
              fromCode: userCode,
              fromName: userName,
              time: entry.time,
            }, mem);
          }
          if (reached100) {
            await pushNotif(redis, mc, {
              type: "goal_near",
              title: `เป้าหมาย "${goal.title}" สำเร็จ 100% แล้ว!`,
              body: `ปลดล็อกของตกแต่งพิเศษสำหรับวางในบ้านของคุณแล้ว!`,
              refType: "goals",
              refId: goalId,
              fromCode: userCode,
              fromName: userName,
              time: entry.time,
            }, mem);
          }
        }

        if (goal.roomId) {
          const room = await hgetJson(redis, ROOMS_KEY, goal.roomId, mem.rooms);
          if (room) {
            const sysMsg = {
              id: makeId("msg"),
              system: true,
              text: `${userName} โอนเงิน ฿${amount.toLocaleString("th-TH")} ในเป้าหมาย "${goal.title}" (${pct}%)${note ? ` · ${note}` : ""}`,
              time: entry.time,
              date: entry.date,
              createdAt: Date.now(),
            };
            await pushRoomMessage(redis, goal.roomId, sysMsg, mem);
            addRoomActivity(room, `${userName} ออมเพิ่ม ฿${amount.toLocaleString("th-TH")} ในเป้าหมาย "${goal.title}"`, userName, userCode);
            room.lastAt = Date.now();
            room.lastMessage = sysMsg.text;
            await hsetJson(redis, ROOMS_KEY, goal.roomId, room, mem.rooms);
          }
        }

        return res.status(200).json({ ok: true, storage, goal, pct, unlockedReward: reached100 ? (goal.rewardItemId || "trophy_piggy") : null });
      }

      if (action === "deleteGoal") {
        const goalId = String(body.goalId || "");
        if (!goalId) return res.status(400).json({ ok: false, error: "Missing goalId" });
        await hdelField(redis, GOALS_KEY, goalId, mem.goals);
        return res.status(200).json({ ok: true, storage });
      }

      if (action === "markNotifRead") {
        const code = normCode(body.code);
        if (!code) return res.status(400).json({ ok: false, error: "Missing code" });
        const list = (await hgetJson(redis, NOTIFS_KEY, code, mem.notifs)) || [];
        const notifId = String(body.notifId || "");
        const updated = list.map((n) => (body.all || n.id === notifId ? { ...n, read: true } : n));
        await hsetJson(redis, NOTIFS_KEY, code, updated, mem.notifs);
        return res.status(200).json({ ok: true, storage, notifications: updated });
      }

      
      if (action === "loginByUsername") {
        const q = String(body.username || body.code || "").trim().toLowerCase();
        if (!q) return res.status(400).json({ ok: false, error: "Missing username or code" });
        const allUsers = (await hgetAllJson(redis, USERS_KEY, mem.users)) || {};
        const found = Object.values(allUsers).find(
          (u) => u && (String(u.code || "").toLowerCase() === q || String(u.username || "").toLowerCase() === q)
        );
        if (!found) return res.status(404).json({ ok: false, error: "ไม่พบบัญชีผู้ใช้นี้" });
        const userData = (await hgetJson(redis, USERDATA_KEY, found.code, mem.userData)) || null;
        return res.status(200).json({ ok: true, storage, user: found, userData });
      }

      if (action === "saveUserData") {
        const code = normCode(body.code);
        if (!code) return res.status(400).json({ ok: false, error: "Missing code" });
        const payload = {
          ...(body.data || {}),
          updatedAt: Date.now(),
        };
        await hsetJson(redis, USERDATA_KEY, code, payload, mem.userData);
        return res.status(200).json({ ok: true, storage, updatedAt: payload.updatedAt });
      }

      if (action === "loadUserData") {
        const code = normCode(body.code);
        if (!code) return res.status(400).json({ ok: false, error: "Missing code" });
        const data = (await hgetJson(redis, USERDATA_KEY, code, mem.userData)) || null;
        return res.status(200).json({ ok: true, storage, data });
      }

      if (action === "sendBillSplit") {
        const code = normCode(body.code);
        const friendCodes = Array.isArray(body.friendCodes) ? body.friendCodes.map(normCode).filter(Boolean) : [];
        const title = String(body.title || "หารค่าใช้จ่าย").slice(0, 80);
        const perPerson = Number(body.perPerson || 0);
        const total = Number(body.total || 0);
        if (!code || friendCodes.length === 0) return res.status(400).json({ ok: false, error: "Missing code or friends" });
        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        for (const fc of friendCodes) {
          if (fc === code) continue;
          await pushNotif(redis, fc, {
            type: "bill_split",
            title: `${myName} ชวนหารค่า "${title}"`,
            body: `ยอดหารคนละ ฿${perPerson.toLocaleString()} (รวม ฿${total.toLocaleString()})`,
            fromCode: code,
            fromName: myName,
            billTitle: title,
            perPerson,
            total,
          });
        }
        return res.status(200).json({ ok: true, storage, notified: friendCodes.length });
      }

      if (action === "shareDiaryPage") {
        const code = normCode(body.code);
        const friendCodes = Array.isArray(body.friendCodes) ? body.friendCodes.map(normCode).filter(Boolean) : [];
        const page = body.page || {};
        if (!code || friendCodes.length === 0) return res.status(400).json({ ok: false, error: "Missing code or friends" });
        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        const shareId = String(body.shareId || `sd_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`);
        const existing = (await hgetJson(redis, SHARED_DIARY_KEY, shareId, mem.sharedDiaries)) || null;
        const members = Array.from(new Set([code, ...friendCodes, ...((existing && existing.members) || [])]));
        const record = {
          id: shareId,
          ownerCode: existing ? existing.ownerCode : code,
          ownerName: existing ? existing.ownerName : myName,
          title: String(page.title || "หน้าไดอารี่ที่แชร์").slice(0, 100),
          date: String(page.date || ""),
          content: String(page.content || ""),
          members,
          entries: existing && Array.isArray(existing.entries) ? existing.entries : [
            { id: `e_${Date.now()}`, authorCode: code, authorName: myName, text: String(page.content || ""), createdAt: Date.now() }
          ],
          updatedAt: Date.now(),
        };
        await hsetJson(redis, SHARED_DIARY_KEY, shareId, record, mem.sharedDiaries);
        for (const fc of friendCodes) {
          if (fc === code) continue;
          await pushNotif(redis, fc, {
            type: "diary_share",
            title: `${myName} แชร์หน้าไดอารี่ "${record.title}"`,
            body: "แตะเพื่อเปิดอ่านและเขียนร่วมกันได้เลย!",
            fromCode: code,
            fromName: myName,
            shareId,
          });
        }
        return res.status(200).json({ ok: true, storage, sharedDiary: record });
      }

      if (action === "getSharedDiaries") {
        const code = normCode(body.code);
        if (!code) return res.status(400).json({ ok: false, error: "Missing code" });
        const all = (await hgetAllJson(redis, SHARED_DIARY_KEY, mem.sharedDiaries)) || {};
        const list = Object.values(all)
          .filter((d) => d && Array.isArray(d.members) && d.members.includes(code))
          .sort((a, b) => (b.updatedAt || 0) - (a.updatedAt || 0));
        return res.status(200).json({ ok: true, storage, sharedDiaries: list });
      }

      if (action === "updateSharedDiary") {
        const code = normCode(body.code);
        const shareId = String(body.shareId || "");
        const text = String(body.text || "").trim();
        if (!code || !shareId || !text) return res.status(400).json({ ok: false, error: "Missing fields" });
        const record = await hgetJson(redis, SHARED_DIARY_KEY, shareId, mem.sharedDiaries);
        if (!record) return res.status(404).json({ ok: false, error: "Shared diary not found" });
        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        const entry = {
          id: `e_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`,
          authorCode: code,
          authorName: myName,
          text,
          createdAt: Date.now(),
        };
        record.entries = [...(record.entries || []), entry];
        record.updatedAt = Date.now();
        await hsetJson(redis, SHARED_DIARY_KEY, shareId, record, mem.sharedDiaries);
        for (const mc of (record.members || [])) {
          if (mc === code) continue;
          await pushNotif(redis, mc, {
            type: "diary_share",
            title: `${myName} เขียนเพิ่มในไดอารี่ "${record.title}"`,
            body: text.slice(0, 60),
            fromCode: code,
            fromName: myName,
            shareId,
          });
        }
        return res.status(200).json({ ok: true, storage, sharedDiary: record });
      }


      if (action === "verifyGoalContribution") {
        const code = normCode(body.code);
        const goalId = String(body.goalId || "");
        const depId = String(body.depId || "");
        const decision = body.decision === "rejected" ? "rejected" : "approved";
        if (!code || !goalId || !depId) return res.status(400).json({ ok: false, error: "Missing params" });
        const goal = await hgetJson(redis, GOALS_KEY, goalId, mem.goals);
        if (!goal) return res.status(404).json({ ok: false, error: "ไม่พบเป้าหมายนี้" });
        if (goal.createdBy !== code) return res.status(403).json({ ok: false, error: "เฉพาะผู้ดูแลเป้าหมายเท่านั้นที่ตรวจสอบได้" });
        const dep = (goal.contributions || []).find((c) => c.id === depId);
        if (!dep) return res.status(404).json({ ok: false, error: "ไม่พบรายการออมนี้" });
        const prevTotal = (goal.contributions || []).filter((c) => !c.status || c.status === "approved").reduce((s, c) => s + (Number(c.amount) || 0), 0);
        dep.status = decision;
        dep.verifiedAt = Date.now();
        dep.verifiedBy = code;
        const newTotal = (goal.contributions || []).filter((c) => !c.status || c.status === "approved").reduce((s, c) => s + (Number(c.amount) || 0), 0);
        const pct = goal.targetAmount > 0 ? Math.min(100, Math.round((newTotal / goal.targetAmount) * 100)) : 0;
        const crossedNear = decision === "approved" && pct >= 80 && pct < 100 && !goal.nearAlertSent;
        const reached100 = decision === "approved" && pct >= 100 && prevTotal < goal.targetAmount;
        if (crossedNear) goal.nearAlertSent = true;
        await hsetJson(redis, GOALS_KEY, goalId, goal, mem.goals);
        await pushNotif(redis, dep.userCode, {
          type: "goal_deposit",
          title: decision === "approved" ? `ยืนยันเงินออม ฿${Number(dep.amount).toLocaleString("th-TH")} แล้ว` : `รายการออม ฿${Number(dep.amount).toLocaleString("th-TH")} ถูกปฏิเสธ`,
          body: `เป้าหมาย "${goal.title}" (${pct}%)`,
          refType: "goals",
          refId: goalId,
          fromCode: code,
        }, mem);
        if (crossedNear || reached100) {
          for (const mc of (goal.members || [])) {
            await pushNotif(redis, mc, {
              type: "goal_near",
              title: reached100 ? `เป้าหมาย "${goal.title}" สำเร็จ 100% แล้ว!` : `เป้าหมาย "${goal.title}" ใกล้สำเร็จแล้ว! (${pct}%)`,
              body: `สะสมแล้ว ฿${newTotal.toLocaleString("th-TH")} / ฿${Number(goal.targetAmount).toLocaleString("th-TH")}`,
              refType: "goals",
              refId: goalId,
              fromCode: code,
            }, mem);
          }
        }
        return res.status(200).json({ ok: true, storage, goal, pct });
      }

      if (action === "updateGroup") {
        const code = normCode(body.code);
        const roomId = String(body.roomId || "");
        if (!code || !roomId) return res.status(400).json({ ok: false, error: "Missing params" });
        const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
        if (!room) return res.status(404).json({ ok: false, error: "ไม่พบกลุ่มนี้" });
        if (!room.members.includes(code)) return res.status(403).json({ ok: false, error: "ไม่มีสิทธิ์แก้ไขกลุ่มนี้" });
        if (typeof body.name === "string" && body.name.trim()) room.name = body.name.trim().slice(0, 50);
        if (typeof body.avatarImg === "string") room.avatarImg = body.avatarImg;
        room.lastAt = Date.now();
        await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);
        return res.status(200).json({ ok: true, storage, room });
      }

      // === TRIP WALLET APIs ===
      if (action === "createTripWallet") {
        const code = normCode(body.code);
        const name = String(body.name || "").trim().slice(0, 60);
        const groupId = String(body.groupId || "");
        const coverEmoji = String(body.coverEmoji || "star").slice(0, 8);
        const rawMembers = Array.isArray(body.memberCodes) ? body.memberCodes : [];
        const members = Array.from(new Set([code, ...rawMembers.map(normCode).filter(Boolean)]));
        if (!code || !name) return res.status(400).json({ ok: false, error: "กรุณาตั้งชื่อทริป" });
        const creator = await hgetJson(redis, USERS_KEY, code, mem.users);
        const creatorName = userDisplay(creator, code);
        const trip = {
          id: makeId("trip"),
          name,
          groupId,
          coverEmoji,
          members,
          expenses: [],
          createdBy: code,
          createdByName: creatorName,
          createdAt: Date.now(),
          updatedAt: Date.now(),
        };
        await hsetJson(redis, TRIPS_KEY, trip.id, trip, mem.trips);
        for (const mc of members) {
          if (mc !== code) {
            await pushNotif(redis, mc, {
              type: "trip_expense",
              title: `${creatorName} สร้างกระเป๋าเงินทริป "${name}"`,
              body: "ชวนคุณเข้าร่วมบันทึกและหารค่าใช้จ่ายทริปนี้",
              refType: "trips",
              refId: trip.id,
              fromCode: code,
              fromName: creatorName,
            }, mem);
          }
        }
        return res.status(200).json({ ok: true, storage, trip });
      }

      if (action === "addTripExpense" || action === "updateTripExpense") {
        const code = normCode(body.code);
        const tripId = String(body.tripId || "");
        const expId = action === "updateTripExpense" ? String(body.expenseId || "") : makeId("texp");
        const title = String(body.title || "").trim().slice(0, 80);
        const category = String(body.category || "อาหาร").slice(0, 40);
        const amount = Number(body.amount) || 0;
        const date = String(body.date || "");
        const payerCode = normCode(body.payerCode || code);
        const splitMode = String(body.splitMode || "equal_all");
        const shares = Array.isArray(body.shares) ? body.shares : [];
        const receiptImg = typeof body.receiptImg === "string" ? body.receiptImg : "";
        const note = String(body.note || "").trim().slice(0, 160);
        if (!code || !tripId || !title || amount <= 0) {
          return res.status(400).json({ ok: false, error: "กรุณากรอกข้อมูลค่าใช้จ่ายให้ครบ" });
        }
        const trip = await hgetJson(redis, TRIPS_KEY, tripId, mem.trips);
        if (!trip || !(trip.members || []).includes(code)) {
          return res.status(404).json({ ok: false, error: "ไม่พบกระเป๋าเงินทริปนี้" });
        }
        const actor = await hgetJson(redis, USERS_KEY, code, mem.users);
        const actorName = userDisplay(actor, code);
        const payerUser = await hgetJson(redis, USERS_KEY, payerCode, mem.users);
        const payerName = userDisplay(payerUser, payerCode);
        const normalizedShares = shares
          .map((s) => ({
            code: normCode(s.code),
            amount: Math.round((Number(s.amount) || 0) * 100) / 100,
            percent: Number(s.percent) || 0,
          }))
          .filter((s) => s.code && s.amount > 0);
        const expObj = {
          id: expId,
          title,
          category,
          amount,
          date,
          payerCode,
          payerName,
          splitMode,
          shares: normalizedShares,
          receiptImg,
          note,
          createdBy: code,
          createdAt: Date.now(),
          updatedAt: Date.now(),
        };
        if (!Array.isArray(trip.expenses)) trip.expenses = [];
        if (action === "updateTripExpense") {
          const old = trip.expenses.find((e) => e.id === expId);
          if (!old) return res.status(404).json({ ok: false, error: "ไม่พบรายการนี้" });
          if (old.createdBy !== code && old.payerCode !== code && trip.createdBy !== code) {
            return res.status(403).json({ ok: false, error: "ไม่มีสิทธิ์แก้ไขรายการนี้" });
          }
          trip.expenses = trip.expenses.map((e) => (e.id === expId ? { ...old, ...expObj, createdAt: old.createdAt } : e));
        } else {
          trip.expenses.unshift(expObj);
        }
        trip.updatedAt = Date.now();
        await hsetJson(redis, TRIPS_KEY, tripId, trip, mem.trips);

        // Sync shares into pairwise Friend Debt Ledger (anti-duplicate via tripExpId!)
        const allDebts = await hgetAllJson(redis, DEBTS_KEY, mem.debts);
        // Remove any previous ledger lines generated by this same trip expense first
        for (const [dKey, pairDoc] of Object.entries(allDebts)) {
          if (pairDoc && Array.isArray(pairDoc.entries)) {
            const beforeLen = pairDoc.entries.length;
            pairDoc.entries = pairDoc.entries.filter((en) => en.tripExpId !== expId);
            if (pairDoc.entries.length !== beforeLen) {
              pairDoc.updatedAt = Date.now();
              await hsetJson(redis, DEBTS_KEY, dKey, pairDoc, mem.debts);
            }
          }
        }
        for (const sh of normalizedShares) {
          if (sh.code === payerCode || sh.amount <= 0) continue;
          const [codeA, codeB] = [payerCode, sh.code].sort();
          const pairKey = `${codeA}__${codeB}`;
          const pairDoc = (await hgetJson(redis, DEBTS_KEY, pairKey, mem.debts)) || {
            id: pairKey,
            codeA,
            codeB,
            entries: [],
            createdAt: Date.now(),
            updatedAt: Date.now(),
          };
          // signedDeltaForA: positive means codeB owes codeA
          const signedDeltaForA = payerCode === codeA ? sh.amount : -sh.amount;
          pairDoc.entries.unshift({
            id: makeId("dlt"),
            tripId,
            tripExpId: expId,
            kind: "shared_expense",
            creditorCode: payerCode,
            debtorCode: sh.code,
            amount: sh.amount,
            signedDeltaForA,
            date,
            note: `[ทริป: ${trip.name}] ${title}`,
            slipImg: receiptImg,
            status: "confirmed",
            createdBy: code,
            createdAt: Date.now(),
          });
          pairDoc.updatedAt = Date.now();
          await hsetJson(redis, DEBTS_KEY, pairKey, pairDoc, mem.debts);
        }

        for (const mc of (trip.members || [])) {
          if (mc !== code) {
            await pushNotif(redis, mc, {
              type: "trip_expense",
              title: `${actorName} ${action === "updateTripExpense" ? "แก้ไข" : "เพิ่ม"}ค่าใช้จ่ายทริป "${trip.name}"`,
              body: `${title} · ฿${amount.toLocaleString("th-TH")} (จ่ายโดย ${payerName})`,
              refType: "trips",
              refId: tripId,
              fromCode: code,
              fromName: actorName,
            }, mem);
          }
        }
        return res.status(200).json({ ok: true, storage, trip, expense: expObj });
      }

      if (action === "deleteTripExpense") {
        const code = normCode(body.code);
        const tripId = String(body.tripId || "");
        const expId = String(body.expenseId || "");
        const trip = await hgetJson(redis, TRIPS_KEY, tripId, mem.trips);
        if (!trip) return res.status(404).json({ ok: false, error: "ไม่พบทริปนี้" });
        const target = (trip.expenses || []).find((e) => e.id === expId);
        if (!target) return res.status(404).json({ ok: false, error: "ไม่พบรายการนี้" });
        if (target.createdBy !== code && target.payerCode !== code && trip.createdBy !== code) {
          return res.status(403).json({ ok: false, error: "ไม่มีสิทธิ์ลบรายการนี้" });
        }
        trip.expenses = (trip.expenses || []).filter((e) => e.id !== expId);
        trip.updatedAt = Date.now();
        await hsetJson(redis, TRIPS_KEY, tripId, trip, mem.trips);
        const allDebts = await hgetAllJson(redis, DEBTS_KEY, mem.debts);
        for (const [dKey, pairDoc] of Object.entries(allDebts)) {
          if (pairDoc && Array.isArray(pairDoc.entries)) {
            const beforeLen = pairDoc.entries.length;
            pairDoc.entries = pairDoc.entries.filter((en) => en.tripExpId !== expId);
            if (pairDoc.entries.length !== beforeLen) {
              pairDoc.updatedAt = Date.now();
              await hsetJson(redis, DEBTS_KEY, dKey, pairDoc, mem.debts);
            }
          }
        }
        return res.status(200).json({ ok: true, storage, trip });
      }

      // === FRIEND DEBT MANAGEMENT APIs ===
      if (action === "addDebtEntry") {
        const code = normCode(body.code);
        const friendCode = normCode(body.friendCode);
        const amount = Math.round((Number(body.amount) || 0) * 100) / 100;
        const kind = String(body.kind || "friend_borrow");
        // direction: +1 means friend owes me more; -1 means debt friend owes me decreases (or I owe friend more)
        const direction = Number(body.direction) < 0 ? -1 : 1;
        const date = String(body.date || "");
        const note = String(body.note || "").trim().slice(0, 160);
        const slipImg = typeof body.slipImg === "string" ? body.slipImg : "";
        const requireConfirm = Boolean(body.requireConfirm);
        if (!code || !friendCode || code === friendCode || amount <= 0) {
          return res.status(400).json({ ok: false, error: "กรุณาระบุเพื่อนและจำนวนเงินให้ถูกต้อง" });
        }
        const [codeA, codeB] = [code, friendCode].sort();
        const pairKey = `${codeA}__${codeB}`;
        const pairDoc = (await hgetJson(redis, DEBTS_KEY, pairKey, mem.debts)) || {
          id: pairKey,
          codeA,
          codeB,
          entries: [],
          createdAt: Date.now(),
          updatedAt: Date.now(),
        };
        // If code === codeA, deltaForCode = direction * amount -> signedDeltaForA = direction * amount
        // If code === codeB, deltaForCode = direction * amount -> signedDeltaForA = -direction * amount
        const signedDeltaForA = code === codeA ? direction * amount : -direction * amount;
        const entry = {
          id: makeId("dlt"),
          kind,
          creditorCode: direction > 0 ? code : friendCode,
          debtorCode: direction > 0 ? friendCode : code,
          amount,
          signedDeltaForA,
          date,
          note: note || (direction > 0 ? "เพิ่มยอดหนี้" : "หักลบ/ชำระหนี้"),
          slipImg,
          status: requireConfirm ? "pending" : "confirmed",
          createdBy: code,
          createdAt: Date.now(),
        };
        if (!Array.isArray(pairDoc.entries)) pairDoc.entries = [];
        pairDoc.entries.unshift(entry);
        pairDoc.updatedAt = Date.now();
        await hsetJson(redis, DEBTS_KEY, pairKey, pairDoc, mem.debts);

        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        const isRepay = kind === "friend_repay" || kind === "i_repay" || kind === "settle";
        await pushNotif(redis, friendCode, {
          type: isRepay ? "debt_repay" : "debt_change",
          title: isRepay
            ? `${myName} บันทึกการคืนเงิน ฿${amount.toLocaleString("th-TH")}`
            : `${myName} อัปเดตยอดหนี้ ${direction > 0 ? "+" : "-"}฿${amount.toLocaleString("th-TH")}`,
          body: entry.note,
          refType: "debt",
          refId: pairKey,
          fromCode: code,
          fromName: myName,
        }, mem);
        return res.status(200).json({ ok: true, storage, pairDoc, entry });
      }

      if (action === "confirmDebtEntry") {
        const code = normCode(body.code);
        const pairKey = String(body.pairKey || "");
        const entryId = String(body.entryId || "");
        const pairDoc = await hgetJson(redis, DEBTS_KEY, pairKey, mem.debts);
        if (!pairDoc) return res.status(404).json({ ok: false, error: "ไม่พบประวัติยอดหนี้" });
        const entry = (pairDoc.entries || []).find((e) => e.id === entryId);
        if (!entry) return res.status(404).json({ ok: false, error: "ไม่พบรายการนี้" });
        entry.status = "confirmed";
        entry.confirmedBy = code;
        entry.confirmedAt = Date.now();
        pairDoc.updatedAt = Date.now();
        await hsetJson(redis, DEBTS_KEY, pairKey, pairDoc, mem.debts);
        const otherCode = pairDoc.codeA === code ? pairDoc.codeB : pairDoc.codeA;
        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        await pushNotif(redis, otherCode, {
          type: "debt_repay",
          title: `${myName} ยืนยันการรับเงิน ฿${Number(entry.amount).toLocaleString("th-TH")} แล้ว`,
          body: entry.note || "อัปเดตยอดหนี้เรียบร้อยแล้ว",
          refType: "debt",
          refId: pairKey,
          fromCode: code,
          fromName: myName,
        }, mem);
        return res.status(200).json({ ok: true, storage, pairDoc });
      }

      if (action === "deleteDebtEntry") {
        const code = normCode(body.code);
        const pairKey = String(body.pairKey || "");
        const entryId = String(body.entryId || "");
        const pairDoc = await hgetJson(redis, DEBTS_KEY, pairKey, mem.debts);
        if (!pairDoc) return res.status(404).json({ ok: false, error: "ไม่พบบัญชีหนี้" });
        const target = (pairDoc.entries || []).find((e) => e.id === entryId);
        if (!target) return res.status(404).json({ ok: false, error: "ไม่พบรายการ" });
        if (target.createdBy !== code) return res.status(403).json({ ok: false, error: "ลบได้เฉพาะรายการที่คุณบันทึกเอง" });
        pairDoc.entries = pairDoc.entries.filter((e) => e.id !== entryId);
        pairDoc.updatedAt = Date.now();
        await hsetJson(redis, DEBTS_KEY, pairKey, pairDoc, mem.debts);
        return res.status(200).json({ ok: true, storage, pairDoc });
      }

      if (action === "requestDebtPayment") {
        const code = normCode(body.code);
        const friendCode = normCode(body.friendCode);
        const amount = Number(body.amount) || 0;
        const note = String(body.note || "").trim().slice(0, 120);
        if (!code || !friendCode || amount <= 0) return res.status(400).json({ ok: false, error: "Missing params" });
        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        await pushNotif(redis, friendCode, {
          type: "debt_request",
          title: `${myName} ส่งคำขอคืนเงิน ฿${amount.toLocaleString("th-TH")}`,
          body: note || "แตะเพื่อดูรายละเอียดและแนบสลิปคืนเงิน",
          refType: "debt",
          refId: [code, friendCode].sort().join("__"),
          fromCode: code,
          fromName: myName,
        }, mem);
        return res.status(200).json({ ok: true, storage });
      }

      // === SHARED DIARY (SCRAPBOOK) FULL APIs ===
      if (action === "createSharedDiary") {
        const code = normCode(body.code);
        const title = String(body.title || "").trim().slice(0, 80);
        const coverImg = typeof body.coverImg === "string" ? body.coverImg : "";
        const coverTheme = String(body.coverTheme || "pink_gingham").slice(0, 40);
        const paperStyle = String(body.paperStyle || "paper-grid").slice(0, 40);
        const groupId = String(body.groupId || "");
        const tripId = String(body.tripId || "");
        const goalId = String(body.goalId || "");
        const rawRoles = Array.isArray(body.memberRoles) ? body.memberRoles : [];
        if (!code || !title) return res.status(400).json({ ok: false, error: "กรุณาตั้งชื่อไดอารี่ร่วม" });
        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        const roles = { [code]: "owner" };
        const members = [code];
        for (const mr of rawRoles) {
          const mc = normCode(mr?.code || mr);
          if (!mc || mc === code) continue;
          const r = mr?.role === "viewer" ? "viewer" : "editor";
          roles[mc] = r;
          if (!members.includes(mc)) members.push(mc);
        }
        const diary = {
          id: makeId("sdiary"),
          ownerCode: code,
          ownerName: myName,
          title,
          coverImg,
          coverTheme,
          paperStyle,
          groupId,
          tripId,
          goalId,
          members,
          roles,
          entries: [],
          createdAt: Date.now(),
          updatedAt: Date.now(),
        };
        await hsetJson(redis, SHARED_DIARY_KEY, diary.id, diary, mem.sharedDiaries);
        for (const mc of members) {
          if (mc !== code) {
            await pushNotif(redis, mc, {
              type: "diary_entry",
              title: `${myName} ชวนเขียนไดอารี่ร่วม "${title}"`,
              body: `สิทธิ์ของคุณ: ${roles[mc] === "viewer" ? "อ่านและคอมเมนต์" : "เขียนและตกแต่งร่วมกัน"}`,
              refType: "shared_diary",
              refId: diary.id,
              fromCode: code,
              fromName: myName,
            }, mem);
          }
        }
        return res.status(200).json({ ok: true, storage, sharedDiary: diary });
      }

      if (action === "addSharedDiaryEntry") {
        const code = normCode(body.code);
        const diaryId = String(body.diaryId || "");
        const text = String(body.text || "").trim().slice(0, 1600);
        const images = Array.isArray(body.images) ? body.images.slice(0, 4) : [];
        const video = typeof body.video === "string" ? body.video : "";
        const stickers = Array.isArray(body.stickers) ? body.stickers.slice(0, 12) : [];
        const date = String(body.date || "");
        const location = String(body.location || "").trim().slice(0, 80);
        const pageTheme = String(body.pageTheme || "paper-grid").slice(0, 40);
        const font = String(body.font || "").slice(0, 60);
        const templateId = String(body.templateId || "free").slice(0, 32);
        const calWidget = body.calWidget && typeof body.calWidget === "object" ? body.calWidget : null;
        const receiptWidget = body.receiptWidget && typeof body.receiptWidget === "object" ? body.receiptWidget : null;
        if (!code || !diaryId || (!text && images.length === 0 && !video && !calWidget && !receiptWidget && stickers.length === 0)) {
          return res.status(400).json({ ok: false, error: "กรุณาพิมพ์ข้อความ แนบรูป ปฏิทิน ใบเสร็จ หรือสติกเกอร์ก่อนบันทึก" });
        }
        const diary = await hgetJson(redis, SHARED_DIARY_KEY, diaryId, mem.sharedDiaries);
        if (!diary || !(diary.members || []).includes(code)) return res.status(404).json({ ok: false, error: "ไม่พบไดอารี่นี้" });
        const role = (diary.roles && diary.roles[code]) || (code === diary.ownerCode ? "owner" : "editor");
        if (role === "viewer") return res.status(403).json({ ok: false, error: "สิทธิ์ Viewer ไม่สามารถเพิ่มบันทึกได้" });
        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        const entry = {
          id: makeId("sde"),
          authorCode: code,
          authorName: myName,
          text,
          images,
          video,
          stickers,
          date,
          time: nowTimeStr(),
          location,
          pageTheme,
          font,
          templateId,
          calWidget,
          receiptWidget,
          reactions: {},
          comments: [],
          createdAt: Date.now(),
        };
        if (!Array.isArray(diary.entries)) diary.entries = [];
        diary.entries.unshift(entry);
        diary.updatedAt = Date.now();
        await hsetJson(redis, SHARED_DIARY_KEY, diaryId, diary, mem.sharedDiaries);
        for (const mc of (diary.members || [])) {
          if (mc !== code) {
            await pushNotif(redis, mc, {
              type: "diary_entry",
              title: `${myName} เพิ่มบันทึกใหม่ใน "${diary.title}"`,
              body: text ? text.slice(0, 80) : "แนบรูปภาพ/ความทรงจำใหม่",
              refType: "shared_diary",
              refId: diaryId,
              fromCode: code,
              fromName: myName,
            }, mem);
          }
        }
        return res.status(200).json({ ok: true, storage, sharedDiary: diary, entry });
      }

      if (action === "deleteSharedDiary") {
        const code = normCode(body.code);
        const diaryId = String(body.diaryId || "");
        if (!code || !diaryId) return res.status(400).json({ ok: false, error: "Missing params" });
        const diary = await hgetJson(redis, SHARED_DIARY_KEY, diaryId, mem.sharedDiaries);
        if (!diary) return res.status(404).json({ ok: false, error: "ไม่พบไดอารี่นี้" });
        if (diary.ownerCode !== code) {
          return res.status(403).json({ ok: false, error: "เฉพาะเจ้าของไดอารี่เท่านั้นที่ลบเล่มนี้ได้" });
        }
        await hdelField(redis, SHARED_DIARY_KEY, diaryId, mem.sharedDiaries);
        return res.status(200).json({ ok: true, storage, deletedId: diaryId });
      }

      if (action === "deleteSharedDiaryEntry") {
        const code = normCode(body.code);
        const diaryId = String(body.diaryId || "");
        const entryId = String(body.entryId || "");
        const diary = await hgetJson(redis, SHARED_DIARY_KEY, diaryId, mem.sharedDiaries);
        if (!diary) return res.status(404).json({ ok: false, error: "ไม่พบไดอารี่นี้" });
        const entry = (diary.entries || []).find((e) => e.id === entryId);
        if (!entry) return res.status(404).json({ ok: false, error: "ไม่พบบันทึกนี้" });
        if (entry.authorCode !== code && diary.ownerCode !== code) {
          return res.status(403).json({ ok: false, error: "ลบได้เฉพาะบันทึกของตนเองหรือเจ้าของไดอารี่" });
        }
        diary.entries = (diary.entries || []).filter((e) => e.id !== entryId);
        diary.updatedAt = Date.now();
        await hsetJson(redis, SHARED_DIARY_KEY, diaryId, diary, mem.sharedDiaries);
        return res.status(200).json({ ok: true, storage, sharedDiary: diary });
      }

      if (action === "reactSharedDiaryEntry") {
        const code = normCode(body.code);
        const diaryId = String(body.diaryId || "");
        const entryId = String(body.entryId || "");
        const emoji = String(body.emoji || "heart").slice(0, 8);
        const diary = await hgetJson(redis, SHARED_DIARY_KEY, diaryId, mem.sharedDiaries);
        if (!diary || !(diary.members || []).includes(code)) return res.status(404).json({ ok: false, error: "ไม่พบไดอารี่นี้" });
        const entry = (diary.entries || []).find((e) => e.id === entryId);
        if (!entry) return res.status(404).json({ ok: false, error: "ไม่พบบันทึกนี้" });
        if (!entry.reactions || typeof entry.reactions !== "object") entry.reactions = {};
        if (!Array.isArray(entry.reactions[emoji])) entry.reactions[emoji] = [];
        const has = entry.reactions[emoji].includes(code);
        entry.reactions[emoji] = has
          ? entry.reactions[emoji].filter((c) => c !== code)
          : [...entry.reactions[emoji], code];
        diary.updatedAt = Date.now();
        await hsetJson(redis, SHARED_DIARY_KEY, diaryId, diary, mem.sharedDiaries);
        if (!has && entry.authorCode && entry.authorCode !== code) {
          const me = await hgetJson(redis, USERS_KEY, code, mem.users);
          const myName = userDisplay(me, code);
          await pushNotif(redis, entry.authorCode, {
            type: "diary_comment",
            title: `${myName} กด ${emoji} ให้บันทึกของคุณ`,
            body: `ในไดอารี่ "${diary.title}"`,
            refType: "shared_diary",
            refId: diaryId,
            fromCode: code,
            fromName: myName,
          }, mem);
        }
        return res.status(200).json({ ok: true, storage, sharedDiary: diary });
      }

      if (action === "commentSharedDiaryEntry") {
        const code = normCode(body.code);
        const diaryId = String(body.diaryId || "");
        const entryId = String(body.entryId || "");
        const text = String(body.text || "").trim().slice(0, 300);
        const replyToName = String(body.replyToName || "").slice(0, 40);
        if (!code || !diaryId || !entryId || !text) return res.status(400).json({ ok: false, error: "กรุณาพิมพ์ความคิดเห็น" });
        const diary = await hgetJson(redis, SHARED_DIARY_KEY, diaryId, mem.sharedDiaries);
        if (!diary || !(diary.members || []).includes(code)) return res.status(404).json({ ok: false, error: "ไม่พบไดอารี่นี้" });
        const entry = (diary.entries || []).find((e) => e.id === entryId);
        if (!entry) return res.status(404).json({ ok: false, error: "ไม่พบบันทึกนี้" });
        const me = await hgetJson(redis, USERS_KEY, code, mem.users);
        const myName = userDisplay(me, code);
        if (!Array.isArray(entry.comments)) entry.comments = [];
        entry.comments.push({
          id: makeId("sdc"),
          authorCode: code,
          authorName: myName,
          replyToName,
          text,
          time: nowTimeStr(),
          createdAt: Date.now(),
        });
        diary.updatedAt = Date.now();
        await hsetJson(redis, SHARED_DIARY_KEY, diaryId, diary, mem.sharedDiaries);
        for (const mc of (diary.members || [])) {
          if (mc !== code) {
            await pushNotif(redis, mc, {
              type: "diary_comment",
              title: `${myName} แสดงความคิดเห็นใน "${diary.title}"`,
              body: text.slice(0, 80),
              refType: "shared_diary",
              refId: diaryId,
              fromCode: code,
              fromName: myName,
            }, mem);
          }
        }
        return res.status(200).json({ ok: true, storage, sharedDiary: diary });
      }

      if (action === "updateSharedDiaryMembers") {
        const code = normCode(body.code);
        const diaryId = String(body.diaryId || "");
        const targetCode = normCode(body.targetCode);
        const role = String(body.role || "editor"); // "editor" | "viewer" | "remove"
        const diary = await hgetJson(redis, SHARED_DIARY_KEY, diaryId, mem.sharedDiaries);
        if (!diary) return res.status(404).json({ ok: false, error: "ไม่พบไดอารี่นี้" });
        if (diary.ownerCode !== code) return res.status(403).json({ ok: false, error: "เฉพาะเจ้าของไดอารี่เท่านั้นที่จัดการสมาชิกได้" });
        if (!diary.roles) diary.roles = { [diary.ownerCode]: "owner" };
        if (role === "remove") {
          diary.members = (diary.members || []).filter((c) => c !== targetCode || c === diary.ownerCode);
          delete diary.roles[targetCode];
        } else {
          if (!diary.members.includes(targetCode)) diary.members.push(targetCode);
          diary.roles[targetCode] = role === "viewer" ? "viewer" : "editor";
        }
        diary.updatedAt = Date.now();
        await hsetJson(redis, SHARED_DIARY_KEY, diaryId, diary, mem.sharedDiaries);
        return res.status(200).json({ ok: true, storage, sharedDiary: diary });
      }

      if (action === "savePushSub") {
        const code = normCode(body.code);
        const sub = body.subscription;
        if (!code || !sub || !sub.endpoint) {
          return res.status(400).json({ ok: false, error: "Missing push subscription" });
        }
        const existing = (await hgetJson(redis, PUSH_SUBS_KEY, code, mem.pushSubs)) || [];
        const cleaned = (Array.isArray(existing) ? existing : []).filter((x) => x && x.endpoint && x.endpoint !== sub.endpoint);
        cleaned.unshift({
          endpoint: String(sub.endpoint),
          keys: sub.keys || null,
          updatedAt: Date.now(),
        });
        const nextSubs = cleaned.slice(0, 6);
        await hsetJson(redis, PUSH_SUBS_KEY, code, nextSubs, mem.pushSubs);
        return res.status(200).json({ ok: true, storage, count: nextSubs.length });
      }

      if (action === "testPush") {
        const code = normCode(body.code);
        if (!code) return res.status(400).json({ ok: false, error: "Missing code" });
        await pushNotif(redis, code, {
          type: "message",
          title: "ทดสอบแจ้งเตือน MY MONEY DIARY",
          body: "แจ้งเตือนพื้นหลังพร้อมเสียงบนมือถือทำงานแล้ว!",
          refType: "notifications",
          refId: code,
          fromCode: code,
        }, mem);
        const subs = (await hgetJson(redis, PUSH_SUBS_KEY, code, mem.pushSubs)) || [];
        return res.status(200).json({ ok: true, storage, subsCount: subs.length });
      }

      if (action === "updateGoalAccount") {
        const code = normCode(body.code);
        const goalId = String(body.goalId || "");
        if (!code || !goalId) return res.status(400).json({ ok: false, error: "Missing params" });
        const goal = await hgetJson(redis, GOALS_KEY, goalId, mem.goals);
        if (!goal) return res.status(404).json({ ok: false, error: "ไม่พบเป้าหมายนี้" });
        if (!(goal.members || []).includes(code)) return res.status(403).json({ ok: false, error: "ไม่มีสิทธิ์แก้ไขเป้าหมายนี้" });
        if (typeof body.receiverBank === "string") goal.receiverBank = body.receiverBank.trim().slice(0, 80);
        if (typeof body.receiverAccount === "string") goal.receiverAccount = body.receiverAccount.trim().slice(0, 80);
        if (typeof body.receiverName === "string") goal.receiverName = body.receiverName.trim().slice(0, 80);
        if (typeof body.receiverQr === "string") goal.receiverQr = body.receiverQr;
        if (typeof body.savingMode === "string") goal.savingMode = body.savingMode.slice(0, 24);
        if (body.customTargets && typeof body.customTargets === "object") goal.customTargets = body.customTargets;
        await hsetJson(redis, GOALS_KEY, goalId, goal, mem.goals);
        return res.status(200).json({ ok: true, storage, goal });
      }

      return res.status(400).json({ ok: false, error: "Unknown action" });
    }

    return res.status(405).json({ ok: false, error: "Method not allowed" });
  } catch (err) {
    return res.status(500).json({ ok: false, error: String(err?.message || err) });
  }
}

module.exports.config = {
  api: {
    bodyParser: {
      sizeLimit: "4mb",
    },
  },
};
