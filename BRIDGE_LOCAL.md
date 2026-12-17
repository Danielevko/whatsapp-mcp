# Local bridge changes (Grok Bot box)

This fork carries local changes to `whatsapp-bridge/` that run on the shared box.

## What changed

- `watch.go` (new): forwards new messages from watched chats to automation webhooks.
  - Watched chats: `/workspace/whatsapp/watch/chats.json` (JIDs, names, optional `targets`).
  - Multiple webhook targets: `/workspace/whatsapp/watch/targets.json` maps target names to a URL and a secret file. `default` is built in.
  - Per-target dedupe tables `webhook_notified` and `webhook_notified_target` in the message DB.
  - Incoming voice notes are transcribed with the local Whisper env under `/workspace/whatsapp/watch/` when present.
  - Connection health: keepalive/disconnect tracking, resume watchdog after box freeze, forced reconnects, and `GET /api/health`.
- `main.go`:
  - Hooks `notifyIfWatched` into live messages and history sync.
  - Extracts text from interactive, list, buttons and template messages and wrapped (ephemeral/view-once) messages.
  - Adds `POST /api/button` to reply to button/list messages.
  - Send/upload timeouts (30 s / 60 s) and a reconnect before sending if the connection looks stale.
  - Keeps the query string of media direct paths (fixes 403 on download).
  - Writes the pairing QR payload to `/workspace/whatsapp/qr.txt`.
  - Shorter keepalive failure window (75 s).
- `go.mod` / `go.sum`: whatsmeow updated to `v0.0.0-20261116124925-2ecca2c913b9` (Go 1.26).

## Configuration kept out of git (no values in this repo)

All of these live in `/workspace/whatsapp/watch/`, outside the repository:

| File / variable | Purpose |
| --- | --- |
| `chats.json` | Watched chats (contains personal JIDs and names) |
| `targets.json` | Extra webhook targets (`finance`, `ryan`) with their URLs and secret file paths |
| `.webhook_secret` | Bearer secret for the `default` webhook target |
| `.webhook_secret_finance`, `.webhook_secret_ryan` | Bearer secrets for the other targets |
| `.webhook_url` | URL of the `default` webhook target (mode 0600). Used if `WA_DEFAULT_WEBHOOK_URL` is not set |
| `WA_DEFAULT_WEBHOOK_URL` (env, optional) | Overrides `.webhook_url` for the `default` target |

The WhatsApp session and message database live in `whatsapp-bridge/store/`, which is gitignored.

## Rebuilding

```bash
cd whatsapp-bridge
go build -o /workspace/whatsapp/wa-bridge .
```

The bridge is normally (re)started with `/workspace/whatsapp/start_bridge.sh`, which runs the binary from `whatsapp-bridge/` so it finds `store/`. Make sure `.webhook_url` (or `WA_DEFAULT_WEBHOOK_URL`) exists before starting a rebuilt binary; otherwise messages routed to the `default` target cannot be delivered.
