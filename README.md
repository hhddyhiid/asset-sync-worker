# sync-pulse

A tiny heartbeat relay service: an HTTP health endpoint plus a WebSocket echo endpoint.

- `GET /healthz` returns a JSON status.
- WebSocket connections on `/` receive a hello frame and answer every message with `pong`.

Run locally: `pip install -r requirements.txt && python app.py` (listens on `0.0.0.0:5000`).
