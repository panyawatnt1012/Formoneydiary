// Vercel Serverless Function: /api/social
// Zero npm dependencies — supports Friends, Chat Rooms, and Shared Savings Goals
// Persistent storage via Upstash Redis / Vercel KV REST API, with automatic in-memory fallback.

const USERS_KEY = "mmd_social_users_v1";
const FRIENDS_KEY = "mmd_social_friends_v1";
const REQ_KEY = "mmd_social_friend_reqs_v1";
const ROOMS_KEY = "mmd_social_rooms_v1";
const GOALS_KEY = "mmd_social_goals_v1";
const MAX_MSGS = 120;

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

import fs from "fs";
import path from "path";

const TMP_STORE_FILE = path.join("/tmp", "mmd_social_fallback_v1.json");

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
    } : {
      users: {},
      friends: {},
      reqs: {},
      rooms: {},
      msgs: {},
      goals: {},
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

function makeId(prefix) {
  return `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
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

      // Default: sync user's friends, rooms, and shared goals
      const code = normCode(req.query?.code);
      if (!code) return res.status(400).json({ ok: false, error: "Missing code" });

      const allUsers = await hgetAllJson(redis, USERS_KEY, mem.users);
      const friendCodes = (await hgetJson(redis, FRIENDS_KEY, code, mem.friends)) || [];
      const friends = friendCodes
        .map((fc) => allUsers[fc] || { code: fc, name: fc, avatar: "🐱" })
        .filter(Boolean);

      const reqMap = (await hgetJson(redis, REQ_KEY, code, mem.reqs)) || {};
      const incomingRequests = Object.entries(reqMap)
        .filter(([, r]) => r && r.status === "pending")
        .map(([fc, r]) => ({
          code: fc,
          ...(allUsers[fc] || { code: fc, name: r.name || fc, avatar: r.avatar || "🐱" }),
          sentAt: r.sentAt || 0,
        }));

      const allRooms = await hgetAllJson(redis, ROOMS_KEY, mem.rooms);
      const rawRooms = Object.values(allRooms)
        .filter((r) => Array.isArray(r?.members) && r.members.includes(code));
      const rooms = [];
      for (const r of rawRooms) {
        const msgs = await getRoomMessages(redis, r.id, mem);
        const lastMsg = msgs.length > 0 ? msgs[msgs.length - 1] : null;
        rooms.push({
          ...r,
          lastMsgId: lastMsg?.id || "",
          lastMsgSenderCode: lastMsg?.senderCode || "",
          lastMsgSenderName: lastMsg?.senderName || "",
          lastMsgText: lastMsg?.text || (lastMsg?.img ? "ส่งรูปภาพ" : ""),
          lastMsgTime: lastMsg?.time || "",
          memberProfiles: r.members.map((mc) => allUsers[mc] || { code: mc, name: mc, avatar: "🐱" }),
        });
      }
      rooms.sort((a, b) => (b.lastAt || b.createdAt || 0) - (a.lastAt || a.createdAt || 0));

      const allGoals = await hgetAllJson(redis, GOALS_KEY, mem.goals);
      const goals = Object.values(allGoals)
        .filter((g) => Array.isArray(g?.members) && g.members.includes(code))
        .map((g) => ({
          ...g,
          memberProfiles: g.members.map((mc) => allUsers[mc] || { code: mc, name: mc, avatar: "🐱" }),
        }))
        .sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0));

      return res.status(200).json({
        ok: true,
        storage,
        profile: allUsers[code] || null,
        friends,
        incomingRequests,
        rooms,
        goals,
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
        const name = String(body.name || "").trim().slice(0, 40) || "ผู้ใช้";
        const avatar = String(body.avatar || "🐱").slice(0, 8);
        if (!code) return res.status(400).json({ ok: false, error: "Missing code" });
        const character = body.character && typeof body.character === "object" ? body.character : null;
        const bio = String(body.bio || "").trim().slice(0, 80);
        const profile = { code, name, avatar, character, bio, updatedAt: Date.now() };
        await hsetJson(redis, USERS_KEY, code, profile, mem.users);
        return res.status(200).json({ ok: true, storage, profile });
      }

      if (action === "addFriend") {
        const code = normCode(body.code);
        const friendCode = normCode(body.friendCode);
        if (!code || !friendCode) return res.status(400).json({ ok: false, error: "กรุณากรอกรหัสเพื่อน" });
        if (code === friendCode) return res.status(400).json({ ok: false, error: "เพิ่มรหัสตัวเองไม่ได้นะ" });

        const targetUser = await hgetJson(redis, USERS_KEY, friendCode, mem.users);
        if (!targetUser) {
          return res.status(404).json({ ok: false, error: "ไม่พบรหัสเพื่อนนี้ (ให้เพื่อนเปิดหน้า 'เพื่อน & แชต' ในแอปก่อนนะ)" });
        }

        const myList = (await hgetJson(redis, FRIENDS_KEY, code, mem.friends)) || [];
        if (myList.includes(friendCode)) {
          return res.status(200).json({ ok: true, storage, alreadyFriend: true, friend: targetUser });
        }

        // Check if target already sent a pending request to me -> auto-accept mutual friendship!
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
          return res.status(200).json({ ok: true, storage, accepted: true, friend: targetUser });
        }

        // Otherwise send a pending friend request to targetUser (mutual approval!)
        const meUser = await hgetJson(redis, USERS_KEY, code, mem.users);
        const theirReqs = (await hgetJson(redis, REQ_KEY, friendCode, mem.reqs)) || {};
        theirReqs[code] = {
          code,
          name: meUser?.name || code,
          avatar: meUser?.avatar || "🐱",
          status: "pending",
          sentAt: Date.now(),
        };
        await hsetJson(redis, REQ_KEY, friendCode, theirReqs, mem.reqs);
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
        const targetUser = await hgetJson(redis, USERS_KEY, requesterCode, mem.users);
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
        const name = String(body.name || "").trim().slice(0, 60) || "ห้องแชตกลุ่ม";
        const rawMembers = Array.isArray(body.memberCodes) ? body.memberCodes : [];
        const members = Array.from(new Set([code, ...rawMembers.map(normCode).filter(Boolean)]));
        if (!code || members.length < 2) {
          return res.status(400).json({ ok: false, error: "เลือกเพื่อนอย่างน้อย 1 คนนะ" });
        }

        // Reuse existing 1-on-1 room if requested
        if (body.direct && members.length === 2) {
          const allRooms = await hgetAllJson(redis, ROOMS_KEY, mem.rooms);
          const existing = Object.values(allRooms).find(
            (r) => r?.direct && Array.isArray(r.members) && r.members.length === 2 && members.every((m) => r.members.includes(m))
          );
          if (existing) return res.status(200).json({ ok: true, storage, room: existing, reused: true });
        }

        const room = {
          id: makeId("room"),
          name,
          direct: Boolean(body.direct && members.length === 2),
          members,
          createdBy: code,
          createdAt: Date.now(),
          lastAt: Date.now(),
          lastMessage: "สร้างห้องแชตแล้ว",
        };
        await hsetJson(redis, ROOMS_KEY, room.id, room, mem.rooms);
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
          time: String(body.time || ""),
          date: String(body.date || ""),
          createdAt: Date.now(),
        };
        await pushRoomMessage(redis, roomId, msg, mem);

        room.lastAt = Date.now();
        room.lastMessage = text ? `${senderName}: ${text.slice(0, 45)}` : `${senderName}: ส่งรูปภาพ`;
        await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);

        return res.status(200).json({ ok: true, storage, message: msg });
      }

      if (action === "createGoal") {
        const code = normCode(body.code);
        const title = String(body.title || "").trim().slice(0, 60);
        const targetAmount = Number(body.targetAmount) || 0;
        const rawMembers = Array.isArray(body.memberCodes) ? body.memberCodes : [];
        const members = Array.from(new Set([code, ...rawMembers.map(normCode).filter(Boolean)]));
        const roomId = String(body.roomId || "");

        if (!code || !title || targetAmount <= 0) {
          return res.status(400).json({ ok: false, error: "กรุณาระบุชื่อเป้าหมายและยอดเงินเป้าหมาย" });
        }

        const goal = {
          id: makeId("goal"),
          title,
          targetAmount,
          members,
          roomId,
          createdBy: code,
          createdAt: Date.now(),
          contributions: [],
        };
        await hsetJson(redis, GOALS_KEY, goal.id, goal, mem.goals);

        if (roomId) {
          const room = await hgetJson(redis, ROOMS_KEY, roomId, mem.rooms);
          if (room) {
            const sysMsg = {
              id: makeId("msg"),
              system: true,
              text: `🎯 สร้างเป้าหมายออมร่วมกัน "${title}" เป้าหมาย ฿${targetAmount.toLocaleString("th-TH")}`,
              time: String(body.time || ""),
              date: String(body.date || ""),
              createdAt: Date.now(),
            };
            await pushRoomMessage(redis, roomId, sysMsg, mem);
            room.lastAt = Date.now();
            room.lastMessage = sysMsg.text;
            await hsetJson(redis, ROOMS_KEY, roomId, room, mem.rooms);
          }
        }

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
          time: String(body.time || ""),
          createdAt: Date.now(),
        };
        if (!Array.isArray(goal.contributions)) goal.contributions = [];
        goal.contributions.unshift(entry);
        await hsetJson(redis, GOALS_KEY, goalId, goal, mem.goals);

        if (goal.roomId) {
          const room = await hgetJson(redis, ROOMS_KEY, goal.roomId, mem.rooms);
          if (room) {
            const sysMsg = {
              id: makeId("msg"),
              system: true,
              text: `💰 ${userName} ออมเพิ่ม ฿${amount.toLocaleString("th-TH")} ในเป้าหมาย "${goal.title}"${note ? ` (${note})` : ""}`,
              time: String(body.time || ""),
              date: String(body.date || ""),
              createdAt: Date.now(),
            };
            await pushRoomMessage(redis, goal.roomId, sysMsg, mem);
            room.lastAt = Date.now();
            room.lastMessage = sysMsg.text;
            await hsetJson(redis, ROOMS_KEY, goal.roomId, room, mem.rooms);
          }
        }

        return res.status(200).json({ ok: true, storage, goal });
      }

      if (action === "deleteGoal") {
        const goalId = String(body.goalId || "");
        if (!goalId) return res.status(400).json({ ok: false, error: "Missing goalId" });
        await hdelField(redis, GOALS_KEY, goalId, mem.goals);
        return res.status(200).json({ ok: true, storage });
      }

      return res.status(400).json({ ok: false, error: "Unknown action" });
    }

    return res.status(405).json({ ok: false, error: "Method not allowed" });
  } catch (err) {
    return res.status(500).json({ ok: false, error: String(err?.message || err) });
  }
}
