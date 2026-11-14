# Secret Circle server

Free Render relay server for Jhon's Secret Circle app (private
friends-only E2EE chat). Node 20, only dependency `ws`.

## What it does

- Registers users on `hello` (nickname, @username, 6-digit invite
  code, ECDH public key). No sign-up, no database.
- Friend requests by 6-digit invite code (`friend_request` /
  `request_result` / `friend_added`), max 10 friends per circle.
- Presence: online/offline + last seen, broadcast to friends.
- Relays E2EE frames between friends only: `key`, `msg` (opaque
  `iv`/`ct`, never decrypted), `read`, `typing`, `expire`,
  `screenshot`. Synthesises `delivered` when a message reaches
  the recipient.
- Queues frames for offline friends and delivers them on
  reconnect (except typing).
- `remove_friend` notifies the other side (`friend_removed`);
  `report` is only counted in the log.
- `GET /health` returns `{ "status": "ok", "online": n }`.

## Deploy (Render free, no card)

1. Create a GitHub repo `secret-circle-server` and upload
   `server.js`, `package.json`, `package-lock.json`,
   `render.yaml`, `README.md`.
2. In Render: New Web Service → connect the repo → free plan.
   Build: `npm install`, Start: `npm start`.
3. The live URL looks like
   `https://secret-circle-server.onrender.com`, and the app
   connects to `wss://secret-circle-server.onrender.com`.
4. Put that `wss://` URL into Secret Circle's `SERVER_URL`.

## Test locally

```sh
npm install
node /tmp/secret-circle-test.js   # 19 checks, Ali + Sara
```

Free tier sleeps after 15 min idle — the first connection after
sleep takes about a minute.
