// Secret Circle — friend relay server.
// Runs on Render free plan (Node 20, `ws` only, no framework).
//
// Implements exactly the WebSocket protocol Secret Circle's client
// speaks (see the protocol comment in the client's index.html).
// The server is a relay + presence + friend-request broker only:
//
// SECURITY MODEL — read this first:
// - Clients generate their own keys on their own phones/browsers.
// - Clients encrypt every chat message BEFORE sending it here.
// - This server only forwards opaque blobs (iv/ct) between friends.
//   It never sees, logs, or stores message plaintext or any key.
// - Nothing is stored on disk or in a database. Friendships live
//   only in memory and are forgotten when the server restarts.
// - Reports are counted in the log only (a username + timestamp),
//   with no message content ever attached.

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_FRIENDS = 10;
const MAX_QUEUE = 100;

const users = new Map(); // username -> user record
const byCode = new Map(); // 6-digit invite code -> username
const pendingByCode = new Map(); // code -> [{fromUsername, from, ts}] requests for codes whose owner has not connected since server start (offline queue)
let reports = 0;

function log(...args) {
  // Only connection / friend-request / report-count events.
  // NEVER log a payload (iv/ct), a key, or message content.
  console.log(new Date().toISOString(), ...args);
}

function send(user, obj) {
  if (user.ws && user.ws.readyState === 1) {
    user.ws.send(JSON.stringify(obj));
  }
}

function isOnline(user) {
  return !!(user.ws && user.ws.readyState === 1);
}

function publicInfo(user) {
  return {
    nickname: user.nickname,
    username: user.username,
    code: user.code,
    pub: user.pub || null,
    pubRaw: user.pubRaw || null,
  };
}

// Deliver a frame now if the recipient is online, otherwise queue
// it (except typing) for delivery when they reconnect.
function deliverTo(user, obj, fromUsername) {
  if (isOnline(user)) {
    send(user, obj);
    return true;
  }
  if (obj.type === 'typing') return false;
  if (user.queue.length < MAX_QUEUE) user.queue.push({ obj, fromUsername: fromUsername || null });
  return false;
}

function flushQueue(user) {
  if (!user.queue.length) return;
  const queued = user.queue.splice(0, user.queue.length);
  for (const entry of queued) {
    const obj = entry.obj;
    send(user, obj);
    // A queued chat message counts as delivered once it is
    // actually handed to the recipient's socket.
    if (obj.type === 'msg' && entry.fromUsername) {
      const sender = users.get(entry.fromUsername);
      if (sender && isOnline(sender)) {
        send(sender, { type: 'delivered', to: user.username, id: obj.id });
      }
    }
  }
}

function broadcastPresence(user, online) {
  const frame = {
    type: 'presence',
    username: user.username,
    online,
    lastSeen: online ? null : Date.now(),
  };
  for (const name of user.friends) {
    const friend = users.get(name);
    if (friend) deliverTo(friend, { ...frame });
  }
}

function handleMessage(user, data) {
  let msg;
  try {
    msg = JSON.parse(data.toString());
  } catch {
    return send(user, { type: 'error', message: 'invalid JSON' });
  }
  if (!msg || typeof msg.type !== 'string') return;

  switch (msg.type) {
    case 'hello': {
      // { nickname, username, code, pub, pubRaw } — no ack is
      // handled by the client; registration happens from this
      // frame alone.
      user.nickname = String(msg.nickname || 'Friend').slice(0, 30) || 'Friend';
      user.username = String(msg.username || '').slice(0, 30);
      user.code = String(msg.code || '').slice(0, 6);
      user.pub = msg.pub || null;
      user.pubRaw = msg.pubRaw || null;
      if (!user.username || !user.code) {
        return send(user, { type: 'error', message: 'hello needs username and code' });
      }
      const codeOwner = byCode.get(user.code);
      if (codeOwner && codeOwner !== user.username) {
        const ownerRec = users.get(codeOwner);
        if (ownerRec && isOnline(ownerRec)) {
          // Rare 6-digit collision with a live user: assign a fresh code.
          let fresh = user.code;
          while (byCode.has(fresh)) fresh = String(100000 + Math.floor(Math.random() * 900000));
          user.code = fresh;
          send(user, { type: 'code_assigned', code: fresh });
          log(`code collision: @${user.username} reassigned code ${fresh}`);
        }
        // Owner offline: latest hello claims the code (their app shows this code).
      }
      byCode.set(user.code, user.username);
      log(`hello: ${user.nickname} (@${user.username}, code ${user.code})`);
      // Offline queue: requests sent to this code before owner ever connected.
      const queuedReqs = pendingByCode.get(user.code) || [];
      if (queuedReqs.length) {
        pendingByCode.delete(user.code);
        for (const q of queuedReqs) {
          if (q.fromUsername === user.username || user.friends.has(q.fromUsername)) continue;
          user.pendingIn.add(q.fromUsername);
          const sender = users.get(q.fromUsername);
          if (sender) sender.pendingOut.add(user.username);
          send(user, { type: 'friend_request', from: q.from });
          log(`queued friend_request delivered: @${q.fromUsername} -> @${user.username}`);
        }
      }
      // Re-send still-pending incoming requests on every reconnect so the
      // Requests section always shows them (client dedupes by username).
      for (const name of user.pendingIn) {
        const sender = users.get(name);
        if (sender && !queuedReqs.some(q => q.fromUsername === name)) {
          send(user, { type: 'friend_request', from: { nickname: sender.nickname, username: sender.username, code: sender.code } });
        }
      }
      // Tell the newcomer which friends are online right now.
      for (const name of user.friends) {
        const friend = users.get(name);
        if (friend) {
          send(user, {
            type: 'presence',
            username: friend.username,
            online: isOnline(friend),
            lastSeen: isOnline(friend) ? null : friend.lastSeen,
          });
        }
      }
      broadcastPresence(user, true);
      flushQueue(user);
      break;
    }

    case 'friend_request': {
      // { code } only — the sender is inferred from the session.
      const code = String(msg.code || '');
      const fail = (reason) => send(user, { type: 'request_result', ok: false, reason });
      if (code === user.code) return fail('self');
      const targetName = byCode.get(code);
      const target = targetName ? users.get(targetName) : null;
      if (!target) {
        // Owner has not connected since server start (offline / server
        // restarted): queue by code, deliver on their next hello.
        if (!/^\d{6}$/.test(code)) return fail('unknown-code');
        const list = pendingByCode.get(code) || [];
        if (list.some(q => q.fromUsername === user.username)) return fail('already-requested');
        if (list.length >= 20) return fail('queue-full');
        list.push({ fromUsername: user.username, ts: Date.now(),
          from: { nickname: user.nickname, username: user.username, code: user.code } });
        pendingByCode.set(code, list);
        send(user, { type: 'request_result', ok: true, queued: true });
        log(`friend_request queued for offline code ${code}: @${user.username}`);
        return;
      }
      if (user.friends.has(target.username)) return fail('already-friends');
      if (user.friends.size >= MAX_FRIENDS) return fail('circle-full');
      if (target.pendingIn.has(user.username)) return fail('already-requested');
      target.pendingIn.add(user.username);
      user.pendingOut.add(target.username);
      deliverTo(target, {
        type: 'friend_request',
        from: { nickname: user.nickname, username: user.username, code: user.code },
      });
      send(user, { type: 'request_result', ok: true });
      log(`friend_request: @${user.username} -> @${target.username}`);
      break;
    }

    case 'accept_request': {
      // { username } — the requester's username. The accepter
      // already adds the friend locally; the server tells the
      // original requester with friend_added.
      const requesterName = String(msg.username || '');
      const requester = users.get(requesterName);
      if (!requester || !user.pendingIn.has(requesterName)) return;
      user.pendingIn.delete(requesterName);
      requester.pendingOut.delete(user.username);
      user.friends.add(requesterName);
      requester.friends.add(user.username);
      const friend = publicInfo(user);
      friend.online = true;
      friend.lastSeen = null;
      deliverTo(requester, { type: 'friend_added', friend });
      // Accepter must ALSO get the requester in their friends list.
      const requesterInfo = publicInfo(requester);
      requesterInfo.online = isOnline(requester);
      requesterInfo.lastSeen = isOnline(requester) ? null : requester.lastSeen;
      send(user, { type: 'friend_added', friend: requesterInfo });
      // The accepter also learns whether the requester is online.
      send(user, {
        type: 'presence',
        username: requester.username,
        online: isOnline(requester),
        lastSeen: isOnline(requester) ? null : requester.lastSeen,
      });
      log(`accept_request: @${user.username} accepted @${requesterName}`);
      break;
    }

    case 'decline_request': {
      const requesterName = String(msg.username || '');
      const requester = users.get(requesterName);
      user.pendingIn.delete(requesterName);
      if (requester) requester.pendingOut.delete(user.username);
      log(`decline_request: @${user.username} declined @${requesterName}`);
      break;
    }

    case 'remove_friend': {
      const name = String(msg.to || '');
      const other = users.get(name);
      user.friends.delete(name);
      user.pendingIn.delete(name);
      user.pendingOut.delete(name);
      if (other) {
        other.friends.delete(user.username);
        other.pendingIn.delete(user.username);
        other.pendingOut.delete(user.username);
        deliverTo(other, { type: 'friend_removed', username: user.username });
      }
      log(`remove_friend: @${user.username} removed @${name}`);
      break;
    }

    case 'report': {
      // { to } only — no reason is ever sent. Count it and log
      // the usernames; no message content is involved.
      reports += 1;
      log(`report: @${user.username} reported @${msg.to} (total ${reports})`);
      break;
    }

    case 'call_invite':
    case 'call_accept':
    case 'call_decline':
    case 'call_end':
    case 'call_busy':
    case 'rtc':
    case 'watch': {
      // WebRTC signaling + Watch Together sync relay between
      // friends. SDP/ICE payloads are opaque (DTLS-SRTP keeps
      // the actual call media end-to-end encrypted; it never
      // passes through this server). Call frames are live-only:
      // never queued, a stale offer is useless.
      const to = String(msg.to || '');
      if (!user.friends.has(to)) return;
      const peer = users.get(to);
      if (!peer || !isOnline(peer)) {
        if (msg.type === 'call_invite') {
          send(user, { type: 'call_unreachable', to, callId: msg.callId || null });
        }
        return;
      }
      const out = { ...msg, type: msg.type, from: user.username };
      delete out.to;
      send(peer, out);
      if (msg.type === 'call_invite') {
        log(`call_invite: @${user.username} -> @${to} (${String(msg.kind || 'call')})`);
      }
      break;
    }

    case 'key':
    case 'msg':
    case 'read':
    case 'typing':
    case 'expire':
    case 'screenshot': {
      // Relay between friends, swapping `to` for `from`.
      // The payload stays opaque — never inspected or logged.
      const to = String(msg.to || '');
      if (!user.friends.has(to)) return;
      const peer = users.get(to);
      if (!peer) return;
      const out = { type: msg.type, from: user.username };
      if (msg.pub !== undefined) out.pub = msg.pub;
      if (msg.pubRaw !== undefined) out.pubRaw = msg.pubRaw;
      if (msg.id !== undefined) out.id = msg.id;
      if (msg.iv !== undefined) out.iv = msg.iv;
      if (msg.ct !== undefined) out.ct = msg.ct;
      if (msg.ts !== undefined) out.ts = msg.ts;
      const delivered = deliverTo(peer, out, user.username);
      if (msg.type === 'msg' && delivered) {
        // The client never sends `delivered` itself — the server
        // synthesises it when the message reaches the peer.
        send(user, { type: 'delivered', to, id: msg.id });
      }
      break;
    }

    default:
      send(user, { type: 'error', message: 'unknown type' });
  }
}

// --- HTTP server: web app at /, health JSON at /health. ---
const fs = require('fs');
const path = require('path');
function indexHtml() {
  try { return fs.readFileSync(path.join(__dirname, 'public', 'index.html'), 'utf8'); } catch { return ''; }
}

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    let online = 0;
    for (const u of users.values()) if (isOnline(u)) online += 1;
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ status: 'ok', online, users: users.size, reports, version: 4, features: ['web', 'chat', 'calls', 'screen-share', 'watch-together', 'group-5'] }));
  } else if (req.url === '/' || req.url === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(indexHtml());
  } else {
    res.writeHead(404);
    res.end('not found');
  }
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  const user = {
    ws,
    nickname: 'Friend',
    username: '',
    code: '',
    pub: null,
    pubRaw: null,
    friends: new Set(),
    pendingIn: new Set(),
    pendingOut: new Set(),
    queue: [],
    lastSeen: null,
  };

  ws.on('message', (data) => {
    // First frame must be hello (it carries the identity).
    if (!user.username) {
      let first;
      try {
        first = JSON.parse(data.toString());
      } catch {
        return;
      }
      if (!first || first.type !== 'hello') return;
      const name = String(first.username || '');
      // Same username reconnecting: carry the old record's
      // friends, pending requests and queued frames over, and
      // drop the old socket if it is still open.
      const prev = users.get(name);
      if (prev && prev !== user) {
        if (prev.ws && prev.ws !== ws) {
          try { prev.ws.close(); } catch { /* already closed */ }
        }
        user.friends = prev.friends;
        user.pendingIn = prev.pendingIn;
        user.pendingOut = prev.pendingOut;
        user.queue = prev.queue;
        user.lastSeen = prev.lastSeen;
        if (prev.code && byCode.get(prev.code) === name) byCode.delete(prev.code);
      }
      if (name) users.set(name, user);
    }
    handleMessage(user, data);
  });

  ws.on('close', () => {
    if (!user.username) return;
    user.ws = null;
    user.lastSeen = Date.now();
    broadcastPresence(user, false);
    log(`disconnected: @${user.username}`);
  });

  ws.on('error', () => { /* socket closed; handled by 'close' */ });
});

server.listen(PORT, () => {
  log(`Secret Circle relay listening on port ${PORT}`);
});
