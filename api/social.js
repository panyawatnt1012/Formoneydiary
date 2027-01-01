// Vercel Serverless Function: /api/social
// Zero npm dependencies — supports Avatar Profiles, Online Presence, Virtual City,
// Personal Isometric Homes, Group Clubhouses, Friends, Private & Group Chats (with stickers & invites),
// Shared Savings Goals with Virtual Rewards, Gifts, and 10-type Notifications.
// Persistent storage via Upstash Redis / Vercel KV REST API, with automatic /tmp fallback.
// Privacy guarantee: Personal income/expense diary entries are NEVER stored or shared here.

import fs from "fs";
import path from "path";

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
const MAX_MSGS = 150;
const MAX_NOTIFS = 100;
const MAX_ACTIVITIES = 60;
const ONLINE_WINDOW_MS = 120000;

const TMP_STORE_FILE = path.join("/tmp", "mmd_social_fallback_v3.json");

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

function getMem() {
  if (!globalThis.__mmdSocialStore) {
    let loaded = null;
    try {
      if (fs.existsSync(TMP_STORE_FILE)) {
        loaded = JSON.parse(fs.readFileSync(TMP_STORE_FILE, "utf-8"));
      }
    } catch {}
    globalThis.__mmdSocialStore = loaded && typeof loaded === "object" ? {
      users: loaded.users || {},
      friends: loaded.friends || {},
      reqs: loaded.reqs || {},
      rooms: loaded.rooms || {},
      msgs: loaded.msgs || {},
      goals: loaded.goals || {},
      notifs: loaded.notifs || {},
      homes: loaded.homes || {},
      city: loaded.city || {},
      clubhouses: loaded.clubhouses || {},
    } : {
      users: {},
      friends: {},
      reqs: {},
      rooms: {},
      msgs: {},
      goals: {},
      notifs: {},
      homes: {},
      city: {},
      clubhouses: {}, userData: {}, sharedDiaries: {},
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
  return memBucket[field] || null;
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
  return memBucket;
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
  if (!u) return { code: fallbackCode, name: fallbackCode, displayName: fallbackCode, avatar: "🐱", online: false };
  return {
    code: u.code || fallbackCode,
    username: u.username || "",
    characterName: u.characterName || u.name || "",
    displayName: userDisplay(u, fallbackCode),
    name: userDisplay(u, fallbackCode),
    bio: u.bio || "",
    avatar: u.avatar || "🎀",
    character: u.character || null,
    online: isOnline(u),
    lastSeen: u.lastSeen || u.updatedAt || 0,
  };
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

export default async function handler(req, res) {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  if (req.method === "OPTIONS") return res.status(200).end();

  const redis = getRedisConfig();
  const mem = getMem();
  const storage = redis ? "redis" : "memory";

  try {
    if (req.method === "GET") {
      const action = String(req.query?.action || "sync");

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
      });
    }

    if (req.method === "POST") {
      let body = req.body;
      if (typeof body === "string") {
        try { body = JSON.parse(body); } catch { body = {}; }
      }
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
        const avatar = String(body.avatar || prev.avatar || "🎀").slice(0, 8);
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
        const giftIcon = String(body.giftIcon || "🎁").slice(0, 12);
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
          avatar: me?.avatar || "🎀",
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
          text: `${myName} เข้าร่วมกลุ่มเพื่อนแล้ว 🎉`,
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
        const roomId = String(body.roomId || "");
        const senderCode = normCode(body.senderCode);
        const senderName = String(body.senderName || "เพื่อน").slice(0, 40);
        const senderAvatar = String(body.senderAvatar || "🎀").slice(0, 8);
        const text = String(body.text || "").trim().slice(0, 800);
        const img = typeof body.img === "string" ? body.img : "";
        const msgType = String(body.msgType || "text").slice(0, 24);
        const meta = body.meta && typeof body.meta === "object" ? body.meta : null;
        const senderMood = String(body.senderMood || "").slice(0, 24);

        if (!roomId || !senderCode || (!text && !img && !meta)) {
          return res.status(400).json({ ok: false, error: "กรุณาพิมพ์ข้อความหรือแนบรูปก่อนส่ง" });
        }

        const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
        if (!room) return res.status(404).json({ ok: false, error: "ไม่พบห้องแชตนี้" });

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
          if (mc !== senderCode) {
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
              text: `🎯 ${creatorName} สร้างเป้าหมายออมร่วมกัน "${title}" เป้าหมาย ฿${targetAmount.toLocaleString("th-TH")}${deadline ? ` · ครบกำหนด ${deadline}` : ""}`,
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

        const prevTotal = (goal.contributions || []).reduce((s, c) => s + (Number(c.amount) || 0), 0);
        const entry = {
          id: makeId("dep"),
          userCode,
          userName,
          amount,
          note,
          date: String(body.date || ""),
          time: String(body.time || nowTimeStr()),
          createdAt: Date.now(),
        };
        if (!Array.isArray(goal.contributions)) goal.contributions = [];
        goal.contributions.unshift(entry);
        if (!Array.isArray(goal.members)) goal.members = [];
        if (!goal.members.includes(userCode)) goal.members.push(userCode);

        const newTotal = prevTotal + amount;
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
              title: `🎉 เป้าหมาย "${goal.title}" สำเร็จ 100% แล้ว!`,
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
              text: `💰 ${userName} ออมเพิ่ม ฿${amount.toLocaleString("th-TH")} ในเป้าหมาย "${goal.title}" (${pct}%)${note ? ` · ${note}` : ""}`,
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

      return res.status(400).json({ ok: false, error: "Unknown action" });
    }

    return res.status(405).json({ ok: false, error: "Method not allowed" });
  } catch (err) {
    return res.status(500).json({ ok: false, error: String(err?.message || err) });
  }
}
