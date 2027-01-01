// Vercel Serverless Function: /api/social
// Zero npm dependencies — supports Onboarding Profiles, Search by Username, Friends,
// Private & Group Chats, Groups with Activity Feed, Shared Savings Goals with Deadlines,
// and 6-type Notifications.
// Persistent storage via Upstash Redis / Vercel KV REST API, with automatic /tmp fallback.

import fs from "fs";
import path from "path";

const USERS_KEY = "mmd_social_users_v1";
const FRIENDS_KEY = "mmd_social_friends_v1";
const REQ_KEY = "mmd_social_friend_reqs_v1";
const ROOMS_KEY = "mmd_social_rooms_v1";
const GOALS_KEY = "mmd_social_goals_v1";
const NOTIFS_KEY = "mmd_social_notifs_v1";
const MAX_MSGS = 150;
const MAX_NOTIFS = 80;
const MAX_ACTIVITIES = 60;

const TMP_STORE_FILE = path.join("/tmp", "mmd_social_fallback_v2.json");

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
    } : {
      users: {},
      friends: {},
      reqs: {},
      rooms: {},
      msgs: {},
      goals: {},
      notifs: {},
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
    if (!mem.msgs[roomId]) mem.msgs[roomId] = [];
    mem.msgs[roomId].push(msg);
    if (mem.msgs[roomId].length > MAX_MSGS) {
      mem.msgs[roomId] = mem.msgs[roomId].slice(-MAX_MSGS);
    }
    flushMem();
  }
}

function normCode(c) {
  return String(c || "").trim().toUpperCase().replace(/[^A-Z0-9-]/g, "");
}

function normUsername(u) {
  return String(u || "").trim().replace(/^@+/, "").toLowerCase().replace(/[^a-z0-9_.]/g, "").slice(0, 24);
}

function makeId(prefix) {
  return `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
}

function nowTimeStr() {
  try {
    return new Date().toLocaleTimeString("th-TH", { hour: "2-digit", minute: "2-digit", timeZone: "Asia/Bangkok" });
  } catch {
    return new Date().toISOString().slice(11, 16);
  }
}

async function pushNotif(redis, targetCode, notif, mem) {
  const tc = normCode(targetCode);
  if (!tc) return;
  const list = (await hgetJson(redis, NOTIFS_KEY, tc, mem.notifs)) || [];
  const rec = {
    id: makeId("ntf"),
    type: notif.type || "info",
    title: String(notif.title || "").slice(0, 120),
    body: String(notif.body || "").slice(0, 220),
    refType: notif.refType || "",
    refId: notif.refId || "",
    fromCode: notif.fromCode || "",
    fromName: notif.fromName || "",
    time: notif.time || nowTimeStr(),
    createdAt: Date.now(),
    read: false,
  };
  list.unshift(rec);
  const trimmed = list.slice(0, MAX_NOTIFS);
  await hsetJson(redis, NOTIFS_KEY, tc, trimmed, mem.notifs);
}

function addRoomActivity(room, text, actorName, actorCode) {
  if (!Array.isArray(room.activities)) room.activities = [];
  room.activities.unshift({
    id: makeId("act"),
    text,
    actorName: actorName || "",
    actorCode: actorCode || "",
    time: nowTimeStr(),
    createdAt: Date.now(),
  });
  if (room.activities.length > MAX_ACTIVITIES) {
    room.activities = room.activities.slice(0, MAX_ACTIVITIES);
  }
}

function userDisplay(u, fallback) {
  if (!u) return fallback || "ผู้ใช้";
  return u.displayName || u.name || u.characterName || u.username || fallback || "ผู้ใช้";
}

export default async function handler(req, res) {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  res.setHeader("Cache-Control", "no-store, max-age=0");

  if (req.method === "OPTIONS") return res.status(200).end();

  const redis = getRedisConfig();
  const storage = redis ? "redis" : "memory";
  const mem = getMem();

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
          return res.status(200).json({ ok: true, storage, available: false, normalized: uname, reason: "Username ต้องมีอย่างน้อย 3 ตัวอักษร (a-z, 0-9, _)" });
        }
        const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
        const conflict = Object.values(allUsers).find(
          (u) => u && normUsername(u.username) === uname && normCode(u.code) !== selfCode
        );
        return res.status(200).json({ ok: true, storage, available: !conflict, normalized: uname });
      }

      if (action === "searchUsers") {
        const q = String(req.query?.q || "").trim().toLowerCase().replace(/^@+/, "");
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
          .slice(0, 20)
          .map((u) => ({
            code: u.code,
            username: u.username || "",
            characterName: u.characterName || u.name || "",
            displayName: userDisplay(u, u.code),
            name: userDisplay(u, u.code),
            bio: u.bio || "",
            avatar: u.avatar || "🐱",
            character: u.character || null,
            isFriend: myFriends.has(u.code),
          }));
        return res.status(200).json({ ok: true, storage, users: matches });
      }

      const code = normCode(req.query?.code);
      if (!code) return res.status(400).json({ ok: false, error: "Missing code" });

      const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
      const friendCodes = (await hgetJson(redis, FRIENDS_KEY, code, mem.friends)) || [];
      const friends = friendCodes
        .map((fc) => {
          const u = allUsers[fc];
          return u ? { ...u, name: userDisplay(u, fc) } : { code: fc, name: fc, displayName: fc, avatar: "🐱" };
        })
        .filter(Boolean);

      const allReqs = await hgetAllJson(redis, REQ_KEY, mem.reqs);
      const reqMap = allReqs[code] || {};
      const incomingRequests = Object.entries(reqMap)
        .filter(([, r]) => r && r.status === "pending")
        .map(([fc, r]) => {
          const u = allUsers[fc];
          return {
            code: fc,
            ...(u || { code: fc, name: r.name || fc, avatar: r.avatar || "🐱" }),
            name: userDisplay(u, r.name || fc),
            sentAt: r.sentAt || 0,
          };
        });

      const outgoingRequests = [];
      Object.entries(allReqs).forEach(([targetCode, tMap]) => {
        if (targetCode !== code && tMap && tMap[code] && tMap[code].status === "pending") {
          const u = allUsers[targetCode];
          outgoingRequests.push({
            code: targetCode,
            ...(u || { code: targetCode, name: targetCode, avatar: "🐱" }),
            name: userDisplay(u, targetCode),
            sentAt: tMap[code].sentAt || 0,
          });
        }
      });

      const allRooms = await hgetAllJson(redis, ROOMS_KEY, mem.rooms);
      const rawRooms = Object.values(allRooms).filter(
        (r) => Array.isArray(r?.members) && r.members.includes(code)
      );
      const rooms = [];
      for (const r of rawRooms) {
        const msgs = await getRoomMessages(redis, r.id, mem);
        const lastMsg = msgs.length > 0 ? msgs[msgs.length - 1] : null;
        const memberProfiles = r.members.map((mc) => {
          const u = allUsers[mc];
          return u ? { ...u, name: userDisplay(u, mc) } : { code: mc, name: mc, avatar: "🐱" };
        });
        const pendingProfiles = (Array.isArray(r.pendingInvites) ? r.pendingInvites : []).map((mc) => {
          const u = allUsers[mc];
          return u ? { ...u, name: userDisplay(u, mc) } : { code: mc, name: mc, avatar: "🐱" };
        });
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
            memberProfiles: (r.members || []).map((mc) => allUsers[mc] || { code: mc, name: mc, avatar: "🐱" }),
          };
        })
        .sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0));

      const allGoals = await hgetAllJson(redis, GOALS_KEY, mem.goals);
      const goals = Object.values(allGoals)
        .filter((g) => Array.isArray(g?.members) && g.members.includes(code))
        .map((g) => ({
          ...g,
          memberProfiles: g.members.map((mc) => {
            const u = allUsers[mc];
            return u ? { ...u, name: userDisplay(u, mc) } : { code: mc, name: mc, avatar: "🐱" };
          }),
          pendingProfiles: (Array.isArray(g.pendingInvites) ? g.pendingInvites : []).map((mc) => {
            const u = allUsers[mc];
            return u ? { ...u, name: userDisplay(u, mc) } : { code: mc, name: mc, avatar: "🐱" };
          }),
        }))
        .sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0));

      const goalInvites = Object.values(allGoals)
        .filter((g) => Array.isArray(g?.pendingInvites) && g.pendingInvites.includes(code))
        .map((g) => {
          const creator = allUsers[g.createdBy];
          return {
            ...g,
            creatorName: userDisplay(creator, g.createdBy),
            memberProfiles: (g.members || []).map((mc) => allUsers[mc] || { code: mc, name: mc, avatar: "🐱" }),
          };
        })
        .sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0));

      const notifications = (await hgetJson(redis, NOTIFS_KEY, code, mem.notifs)) || [];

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
        if (username) {
          const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
          const conflict = Object.values(allUsers).find(
            (u) => u && normUsername(u.username) === username && normCode(u.code) !== code
          );
          if (conflict) {
            return res.status(409).json({ ok: false, error: `Username @${username} มีคนใช้แล้ว กรุณาเลือกชื่ออื่น` });
          }
        }
        const displayName = String(body.displayName || body.name || "").trim().slice(0, 40) || "ผู้ใช้";
        const characterName = String(body.characterName || displayName).trim().slice(0, 40) || displayName;
        const avatar = String(body.avatar || "🐱").slice(0, 8);
        const character = body.character && typeof body.character === "object" ? body.character : null;
        const bio = String(body.bio || "").trim().slice(0, 120);
        const profile = {
          code,
          username,
          characterName,
          displayName,
          name: displayName,
          avatar,
          character,
          bio,
          updatedAt: Date.now(),
        };
        await hsetJson(redis, USERS_KEY, code, profile, mem.users);
        return res.status(200).json({ ok: true, storage, profile });
      }

      if (action === "addFriend") {
        const code = normCode(body.code);
        const rawTarget = String(body.friendCode || body.query || "").trim();
        if (!code || !rawTarget) return res.status(400).json({ ok: false, error: "กรุณากรอกชื่อ, @username หรือรหัสเพื่อน" });

        const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
        const cleanCode = normCode(rawTarget);
        const cleanUname = normUsername(rawTarget);

        let targetUser = allUsers[cleanCode] || null;
        if (!targetUser && cleanUname) {
          targetUser = Object.values(allUsers).find((u) => u && normUsername(u.username) === cleanUname) || null;
        }
        if (!targetUser) {
          const ql = rawTarget.toLowerCase();
          targetUser = Object.values(allUsers).find(
            (u) => u && (String(u.displayName || u.name || "").toLowerCase() === ql || String(u.characterName || "").toLowerCase() === ql)
          ) || null;
        }

        if (!targetUser) {
          return res.status(404).json({ ok: false, error: "ไม่พบผู้ใช้นี้ (ให้เพื่อนเปิดแอปและสร้างโปรไฟล์ก่อนนะ)" });
        }

        const friendCode = normCode(targetUser.code);
        if (code === friendCode) return res.status(400).json({ ok: false, error: "เพิ่มตัวเองเป็นเพื่อนไม่ได้นะ" });

        const myList = (await hgetJson(redis, FRIENDS_KEY, code, mem.friends)) || [];
        if (myList.includes(friendCode)) {
          return res.status(200).json({ ok: true, storage, alreadyFriend: true, friend: targetUser });
        }

        const meUser = allUsers[code];
        const meName = userDisplay(meUser, code);

        const myReqs = (await hgetJson(redis, REQ_KEY, code, mem.reqs)) || {};
        if (myReqs[friendCode] && myReqs[friendCode].status === "pending") {
          delete myReqs[friendCode];
          await hsetJson(redis, REQ_KEY, code, myReqs, mem.reqs);
          myList.push(friendCode);
          await hsetJson(redis, FRIENDS_KEY, code, myList, mem.friends);
          const theirList = (await hgetJson(redis, FRIENDS_KEY, friendCode, mem.friends)) || [];
          if (!theirList.includes(code)) {
            theirList.push(code);
            await hsetJson(redis, FRIENDS_KEY, friendCode, theirList, mem.friends);
          }
          await pushNotif(redis, friendCode, {
            type: "friend",
            title: "เพื่อนใหม่ตอบรับแล้ว!",
            body: `${meName} ตอบรับคำขอและเป็นเพื่อนกับคุณแล้ว`,
            refType: "friends",
            refId: code,
            fromCode: code,
            fromName: meName,
          }, mem);
          return res.status(200).json({ ok: true, storage, accepted: true, friend: targetUser });
        }

        const theirReqs = (await hgetJson(redis, REQ_KEY, friendCode, mem.reqs)) || {};
        theirReqs[code] = {
          code,
          name: meName,
          username: meUser?.username || "",
          avatar: meUser?.avatar || "🐱",
          status: "pending",
          sentAt: Date.now(),
        };
        await hsetJson(redis, REQ_KEY, friendCode, theirReqs, mem.reqs);
        await pushNotif(redis, friendCode, {
          type: "friend",
          title: "มีคำขอเป็นเพื่อนใหม่!",
          body: `${meName}${meUser?.username ? ` (@${meUser.username})` : ""} ส่งคำขอเป็นเพื่อนถึงคุณ`,
          refType: "friends",
          refId: code,
          fromCode: code,
          fromName: meName,
        }, mem);
        return res.status(200).json({ ok: true, storage, pending: true, friend: targetUser });
      }

      if (action === "acceptFriend") {
        const code = normCode(body.code);
        const requesterCode = normCode(body.requesterCode);
        if (!code || !requesterCode) return res.status(400).json({ ok: false, error: "Missing params" });

        const myReqs = (await hgetJson(redis, REQ_KEY, code, mem.reqs)) || {};
        delete myReqs[requesterCode];
        await hsetJson(redis, REQ_KEY, code, myReqs, mem.reqs);

        const myList = (await hgetJson(redis, FRIENDS_KEY, code, mem.friends)) || [];
        if (!myList.includes(requesterCode)) {
          myList.push(requesterCode);
          await hsetJson(redis, FRIENDS_KEY, code, myList, mem.friends);
        }
        const theirList = (await hgetJson(redis, FRIENDS_KEY, requesterCode, mem.friends)) || [];
        if (!theirList.includes(code)) {
          theirList.push(code);
          await hsetJson(redis, FRIENDS_KEY, requesterCode, theirList, mem.friends);
        }
        const meUser = await hgetJson(redis, USERS_KEY, code, mem.users);
        const targetUser = await hgetJson(redis, USERS_KEY, requesterCode, mem.users);
        await pushNotif(redis, requesterCode, {
          type: "friend",
          title: "เป็นเพื่อนกันแล้ว!",
          body: `${userDisplay(meUser, code)} ยอมรับคำขอเป็นเพื่อนของคุณแล้ว`,
          refType: "friends",
          refId: code,
          fromCode: code,
          fromName: userDisplay(meUser, code),
        }, mem);
        return res.status(200).json({ ok: true, storage, friend: targetUser });
      }

      if (action === "rejectFriend") {
        const code = normCode(body.code);
        const requesterCode = normCode(body.requesterCode);
        if (!code || !requesterCode) return res.status(400).json({ ok: false, error: "Missing params" });

        const myReqs = (await hgetJson(redis, REQ_KEY, code, mem.reqs)) || {};
        delete myReqs[requesterCode];
        await hsetJson(redis, REQ_KEY, code, myReqs, mem.reqs);
        return res.status(200).json({ ok: true, storage });
      }

      if (action === "cancelRequest") {
        const code = normCode(body.code);
        const targetCode = normCode(body.targetCode);
        if (!code || !targetCode) return res.status(400).json({ ok: false, error: "Missing params" });
        const theirReqs = (await hgetJson(redis, REQ_KEY, targetCode, mem.reqs)) || {};
        delete theirReqs[code];
        await hsetJson(redis, REQ_KEY, targetCode, theirReqs, mem.reqs);
        return res.status(200).json({ ok: true, storage });
      }

      if (action === "removeFriend") {
        const code = normCode(body.code);
        const friendCode = normCode(body.friendCode);
        if (!code || !friendCode) return res.status(400).json({ ok: false, error: "Missing params" });

        const myList = ((await hgetJson(redis, FRIENDS_KEY, code, mem.friends)) || []).filter((x) => x !== friendCode);
        await hsetJson(redis, FRIENDS_KEY, code, myList, mem.friends);

        const theirList = ((await hgetJson(redis, FRIENDS_KEY, friendCode, mem.friends)) || []).filter((x) => x !== code);
        await hsetJson(redis, FRIENDS_KEY, friendCode, theirList, mem.friends);

        return res.status(200).json({ ok: true, storage });
      }

      if (action === "createRoom") {
        const code = normCode(body.code);
        const name = String(body.name || "").trim().slice(0, 60) || "กลุ่มเพื่อน";
        const rawMembers = Array.isArray(body.memberCodes) ? body.memberCodes : [];
        const invited = Array.from(new Set(rawMembers.map(normCode).filter((x) => x && x !== code)));
        const isDirect = Boolean(body.direct && invited.length === 1);

        if (!code || (isDirect && invited.length < 1)) {
          return res.status(400).json({ ok: false, error: "เลือกเพื่อนอย่างน้อย 1 คนนะ" });
        }

        const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
        const meName = userDisplay(allUsers[code], code);

        if (isDirect) {
          const members = [code, invited[0]];
          const allRooms = await hgetAllJson(redis, ROOMS_KEY, mem.rooms);
          const existing = Object.values(allRooms).find(
            (r) => r?.direct && Array.isArray(r.members) && r.members.length === 2 && members.every((m) => r.members.includes(m))
          );
          if (existing) return res.status(200).json({ ok: true, storage, room: existing, reused: true });

          const room = {
            id: makeId("room"),
            name,
            direct: true,
            isGroup: false,
            members,
            pendingInvites: [],
            createdBy: code,
            createdAt: Date.now(),
            lastAt: Date.now(),
            lastMessage: "เริ่มการสนทนาส่วนตัวแล้ว",
            activities: [],
          };
          await hsetJson(redis, ROOMS_KEY, room.id, room, mem.rooms);
          return res.status(200).json({ ok: true, storage, room });
        }

        const useInviteFlow = body.inviteOnly !== false;
        const room = {
          id: makeId("grp"),
          name,
          direct: false,
          isGroup: true,
          members: useInviteFlow ? [code] : [code, ...invited],
          pendingInvites: useInviteFlow ? invited : [],
          createdBy: code,
          createdAt: Date.now(),
          lastAt: Date.now(),
          lastMessage: `${meName} สร้างกลุ่ม "${name}"`,
          activities: [],
        };
        addRoomActivity(room, `${meName} สร้างกลุ่ม "${name}"`, meName, code);
        if (invited.length > 0) {
          const invNames = invited.map((ic) => userDisplay(allUsers[ic], ic)).join(", ");
          addRoomActivity(room, `${meName} เชิญ ${invNames} เข้ากลุ่ม`, meName, code);
        }
        await hsetJson(redis, ROOMS_KEY, room.id, room, mem.rooms);

        for (const ic of invited) {
          await pushNotif(redis, ic, {
            type: "group_invite",
            title: "ได้รับคำเชิญเข้ากลุ่ม!",
            body: `${meName} เชิญคุณเข้าร่วมกลุ่ม "${name}"`,
            refType: "groups",
            refId: room.id,
            fromCode: code,
            fromName: meName,
          }, mem);
        }
        return res.status(200).json({ ok: true, storage, room });
      }

      if (action === "acceptGroupInvite") {
        const code = normCode(body.code);
        const roomId = String(body.roomId || "");
        if (!code || !roomId) return res.status(400).json({ ok: false, error: "Missing params" });
        const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
        if (!room) return res.status(404).json({ ok: false, error: "ไม่พบกลุ่มนี้" });

        room.pendingInvites = (room.pendingInvites || []).filter((x) => x !== code);
        if (!Array.isArray(room.members)) room.members = [];
        if (!room.members.includes(code)) room.members.push(code);

        const meUser = await hgetJson(redis, USERS_KEY, code, mem.users);
        const meName = userDisplay(meUser, code);
        addRoomActivity(room, `${meName} เข้าร่วมกลุ่มแล้ว`, meName, code);
        room.lastAt = Date.now();
        room.lastMessage = `${meName} เข้าร่วมกลุ่มแล้ว`;
        await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);

        await pushRoomMessage(redis, roomId, {
          id: makeId("msg"),
          system: true,
          text: `🎉 ${meName} เข้าร่วมกลุ่ม "${room.name}" แล้ว`,
          time: nowTimeStr(),
          createdAt: Date.now(),
        }, mem);

        for (const mc of room.members) {
          if (mc !== code) {
            await pushNotif(redis, mc, {
              type: "group_invite",
              title: `สมาชิกใหม่ในกลุ่ม ${room.name}`,
              body: `${meName} ตอบรับคำเชิญเข้าร่วมกลุ่มแล้ว`,
              refType: "groups",
              refId: roomId,
              fromCode: code,
              fromName: meName,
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
        room.pendingInvites = (room.pendingInvites || []).filter((x) => x !== code);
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
        if ((room.members || []).includes(memberCode)) {
          return res.status(200).json({ ok: true, storage, alreadyMember: true, room });
        }
        if (!Array.isArray(room.pendingInvites)) room.pendingInvites = [];
        if (!room.pendingInvites.includes(memberCode)) room.pendingInvites.push(memberCode);

        const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
        const meName = userDisplay(allUsers[code], code);
        const targetName = userDisplay(allUsers[memberCode], memberCode);
        addRoomActivity(room, `${meName} ส่งคำเชิญให้ ${targetName} เข้ากลุ่ม`, meName, code);
        await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);

        await pushNotif(redis, memberCode, {
          type: "group_invite",
          title: "ได้รับคำเชิญเข้ากลุ่ม!",
          body: `${meName} เชิญคุณเข้าร่วมกลุ่ม "${room.name}"`,
          refType: "groups",
          refId: roomId,
          fromCode: code,
          fromName: meName,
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

        room.members = (room.members || []).filter((x) => x !== memberCode);
        room.pendingInvites = (room.pendingInvites || []).filter((x) => x !== memberCode);

        const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
        const meName = userDisplay(allUsers[code], code);
        const targetName = userDisplay(allUsers[memberCode], memberCode);
        addRoomActivity(room, memberCode === code ? `${meName} ออกจากกลุ่ม` : `${meName} ลบ ${targetName} ออกจากกลุ่ม`, meName, code);
        await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);
        return res.status(200).json({ ok: true, storage, room });
      }

      if (action === "sendMessage") {
        const roomId = String(body.roomId || "");
        const senderCode = normCode(body.senderCode);
        const senderName = String(body.senderName || "เพื่อน").slice(0, 40);
        const senderAvatar = String(body.senderAvatar || "🐱").slice(0, 8);
        const text = String(body.text || "").trim().slice(0, 800);
        const img = typeof body.img === "string" ? body.img : "";

        if (!roomId || !senderCode || (!text && !img)) {
          return res.status(400).json({ ok: false, error: "กรุณาพิมพ์ข้อความหรือแนบรูปก่อนส่ง" });
        }

        const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
        if (!room) return res.status(404).json({ ok: false, error: "ไม่พบห้องแชตนี้" });

        const msg = {
          id: makeId("msg"),
          senderCode,
          senderName,
          senderAvatar,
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
            await pushNotif(redis, mc, {
              type: "message",
              title: `ข้อความใหม่จาก ${senderName}`,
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

        if (!code || !title || targetAmount <= 0) {
          return res.status(400).json({ ok: false, error: "กรุณาระบุชื่อเป้าหมายและยอดเงินเป้าหมาย" });
        }

        const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
        const meName = userDisplay(allUsers[code], code);

        const goal = {
          id: makeId("goal"),
          title,
          targetAmount,
          deadline,
          members: [code],
          pendingInvites: invited,
          roomId,
          createdBy: code,
          createdAt: Date.now(),
          contributions: [],
          nearNotified: false,
          doneNotified: false,
        };
        await hsetJson(redis, GOALS_KEY, goal.id, goal, mem.goals);

        for (const ic of invited) {
          await pushNotif(redis, ic, {
            type: "goal_invite",
            title: "ได้รับคำเชิญเข้าร่วมเป้าหมาย!",
            body: `${meName} ชวนคุณออมร่วมกันในเป้าหมาย "${title}" (฿${targetAmount.toLocaleString("th-TH")})`,
            refType: "goals",
            refId: goal.id,
            fromCode: code,
            fromName: meName,
          }, mem);
        }

        if (roomId) {
          const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
          if (room) {
            const sysMsg = {
              id: makeId("msg"),
              system: true,
              text: `🎯 ${meName} สร้างเป้าหมายออมร่วมกัน "${title}" เป้า ฿${targetAmount.toLocaleString("th-TH")}${deadline ? ` (ครบกำหนด ${deadline})` : ""}`,
              time: String(body.time || nowTimeStr()),
              date: String(body.date || ""),
              createdAt: Date.now(),
            };
            await pushRoomMessage(redis, roomId, sysMsg, mem);
            addRoomActivity(room, `${meName} สร้างเป้าหมายประจำกลุ่ม "${title}"`, meName, code);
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

        goal.pendingInvites = (goal.pendingInvites || []).filter((x) => x !== code);
        if (!Array.isArray(goal.members)) goal.members = [];
        if (!goal.members.includes(code)) goal.members.push(code);
        await hsetJson(redis, GOALS_KEY, goalId, goal, mem.goals);

        const meUser = await hgetJson(redis, USERS_KEY, code, mem.users);
        const meName = userDisplay(meUser, code);
        for (const mc of goal.members) {
          if (mc !== code) {
            await pushNotif(redis, mc, {
              type: "goal_invite",
              title: `เพื่อนเข้าร่วมเป้าหมาย "${goal.title}"`,
              body: `${meName} ตอบรับคำเชิญและร่วมออมกับคุณแล้ว`,
              refType: "goals",
              refId: goalId,
              fromCode: code,
              fromName: meName,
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
        goal.pendingInvites = (goal.pendingInvites || []).filter((x) => x !== code);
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
        if ((goal.members || []).includes(memberCode)) {
          return res.status(200).json({ ok: true, storage, alreadyMember: true, goal });
        }
        if (!Array.isArray(goal.pendingInvites)) goal.pendingInvites = [];
        if (!goal.pendingInvites.includes(memberCode)) goal.pendingInvites.push(memberCode);
        await hsetJson(redis, GOALS_KEY, goalId, goal, mem.goals);

        const meUser = await hgetJson(redis, USERS_KEY, code, mem.users);
        const meName = userDisplay(meUser, code);
        await pushNotif(redis, memberCode, {
          type: "goal_invite",
          title: "ได้รับคำเชิญเข้าร่วมเป้าหมาย!",
          body: `${meName} ชวนคุณออมร่วมกันในเป้าหมาย "${goal.title}"`,
          refType: "goals",
          refId: goalId,
          fromCode: code,
          fromName: meName,
        }, mem);
        return res.status(200).json({ ok: true, storage, goal });
      }

      if (action === "contributeGoal") {
        const goalId = String(body.goalId || "");
        const userCode = normCode(body.userCode);
        const userName = String(body.userName || "เพื่อน").slice(0, 40);
        const amount = Number(body.amount) || 0;
        const note = String(body.note || "").trim().slice(0, 80);

        if (!goalId || !userCode || amount <= 0) {
          return res.status(400).json({ ok: false, error: "กรุณาระบุยอดเงินที่ออมเพิ่ม" });
        }

        const goal = await hgetJson(redis, GOALS_KEY, goalId, mem.goals);
        if (!goal) return res.status(404).json({ ok: false, error: "ไม่พบเป้าหมายนี้" });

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

        const totalSaved = goal.contributions.reduce((acc, c) => acc + (Number(c.amount) || 0), 0);
        const pct = goal.targetAmount > 0 ? Math.round((totalSaved / goal.targetAmount) * 100) : 0;

        const notifyNear = pct >= 80 && pct < 100 && !goal.nearNotified;
        const notifyDone = pct >= 100 && !goal.doneNotified;
        if (notifyNear) goal.nearNotified = true;
        if (notifyDone) { goal.nearNotified = true; goal.doneNotified = true; }

        await hsetJson(redis, GOALS_KEY, goalId, goal, mem.goals);

        for (const mc of (goal.members || [])) {
          if (mc !== userCode) {
            await pushNotif(redis, mc, {
              type: "goal_deposit",
              title: `${userName} เพิ่มเงินออมแล้ว!`,
              body: `ออมเพิ่ม ฿${amount.toLocaleString("th-TH")} ในเป้าหมาย "${goal.title}" (${pct}%)`,
              refType: "goals",
              refId: goalId,
              fromCode: userCode,
              fromName: userName,
              time: entry.time,
            }, mem);
          }
        }

        if (notifyNear || notifyDone) {
          for (const mc of (goal.members || [])) {
            await pushNotif(redis, mc, {
              type: "goal_near",
              title: notifyDone ? `🎉 เป้าหมาย "${goal.title}" สำเร็จแล้ว!` : `🔥 เป้าหมาย "${goal.title}" ใกล้สำเร็จแล้ว!`,
              body: notifyDone
                ? `ออมครบ ฿${totalSaved.toLocaleString("th-TH")} / ฿${goal.targetAmount.toLocaleString("th-TH")} (100%)`
                : `สะสมได้ ${pct}% แล้ว (฿${totalSaved.toLocaleString("th-TH")} / ฿${goal.targetAmount.toLocaleString("th-TH")}) อีกนิดเดียว!`,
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

        return res.status(200).json({ ok: true, storage, goal, pct });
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

      return res.status(400).json({ ok: false, error: "Unknown action" });
    }

    return res.status(405).json({ ok: false, error: "Method not allowed" });
  } catch (err) {
    return res.status(500).json({ ok: false, error: String(err?.message || err) });
  }
}
