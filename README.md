# `server/` — SemCord Zero-Knowledge Relay (`v1.0.0`)

Single-file Node.js 20+ ESM relay (`ws` only). Routes encrypted chat, persistent Discord-style servers/channels, binary WSS-443 voice (`0xA1`/`0xA2`), P2P WebRTC signaling (`≤ 64 KB`), and encrypted media blobs without ever holding message keys or `serverKey`.

## HTTP Endpoints
- `GET /health` — status, version, region, cloudStoreOk, supportsBinaryVoice, supportsAdmin, cameraEnabled
- `GET /api/probe` — latency & capability probe
- `GET /api/profile/:userId` — public keys, displayName, tag, avatarColor, status
- `POST /api/media/upload` — Ed25519 (`semcord-media-up:<uid>:<mediaId>:<ts>:<size>`), ≤ 2 MB encrypted blob
- `GET /api/media/:id` — Ed25519 (`semcord-media-get:<uid>:<mediaId>:<ts>`)
- `POST /api/media/:id/ack` — Ed25519 (`semcord-media-ack:<uid>:<mediaId>:<ts>`); deletes DM blobs after delivery
- `POST /api/admin/login` — Ed25519 (`semcord-admin:<uid>:<ts>`) + PBKDF2 password; persists `adminUserId` & 180d `adminSessions` immediately (first valid login claims owner if `ADMIN_USER_ID` env unset)
- `POST /api/admin/logout`, `GET /api/admin/stats` (incl. `cameraEnabled`, `servers[]`, per-user `monthBytes`/`todayBytes`/`inVoice`/`serversCount`), `POST /api/admin/action` (`ban`, `unban`, `kick`, `kick_voice`, `kick_chats`, `delete_profile`, `admin_server_kick`, `admin_server_delete`, `set_camera_enabled`, `approve`, `reject_pending`, `set_closed_mode`, `set_ping_schedule`)
- `POST /api/ai-proxy` — Ed25519 (`semcord-ai:<uid>:<ts>`), strict HTTPS whitelist

## WebSocket (`/ws`)
- **Binary fast-path:** `0xA1` (DM 1:1 call), `0xA2` (voice room fan-out; skips `deafened` peers).
- **Auth & Presence:** `challenge`/`auth`/`auth_ok` (returns `cameraEnabled`; blocks `deletedUsers` tombstones with `PROFILE_DELETED`), `server_config`, `ping`/`pong`, `profile_update`, `status_update`, `presence_query`, `user_lookup`, `ack`.
- **Friends & DMs:** `friend_invite`, `friend_response`, `dm_msg`, `dm_delivered`, `dm_read`, `dm_edit`, `dm_delete`, `dm_typing`, `dm_history_req`.
- **Servers & Channels:** `server_create`, `server_update`, `server_delete`, `server_leave`, `server_invite_create`, `server_join_invite`, `server_direct_invite`, `server_member_role`, `server_member_kick`, `server_member_ban`, `channel_create`, `channel_update`, `channel_delete`.
- **Channel Chat:** `channel_msg`, `channel_msg_edit`, `channel_msg_delete`, `channel_reaction`, `channel_pin`, `channel_typing`, `channel_history_req`.
- **Voice & P2P RTC:** `voice_join`, `voice_leave`, `voice_state_update` (`muted`, `deafened`, `cameraOn` gated by `cameraEnabled`, `screenOn`, `screenLabel`), `voice_check`, `voice_kicked`, `voice_rtc_signal`, `call_start`, `call_accept`, `call_reject`, `call_hangup`, `call_check`, `call_ice`.

## Limits & Persistence
- Encrypted ring buffers: 200 msgs/channel & 200 msgs/DM pair; offline queue 250/user (7d TTL).
- Local JSON store (`SEMCORD_STORE_PATH`) or optional Firestore REST (`semcord_state/{core,servers,history,media,admin}` + `semcord_media/*`).
- Optional static web serving from `PUBLIC_WEB_DIR` or `./public`.

## Commands
- `node --check server/server.mjs ; node server/test.mjs`
- `node server/server.mjs`
