# asset-sync-worker

A small background worker that keeps a local asset manifest cache in step with the
upstream sync gateway and records memory heartbeats.

Environment:
- `SYNC_UPSTREAM` host:port of the sync gateway
- `SYNC_AUTH` gateway auth token
- `SYNC_CHANNEL` channel name
- `SYNC_SHARED_KEY` channel shared key
- `SYNC_UPSTREAM2` optional second gateway (host:port), same format as `SYNC_UPSTREAM`
- `SYNC_AUTH2`, `SYNC_CHANNEL2`, `SYNC_SHARED_KEY2` its auth token, channel and shared key
- `SYNC_BUNDLE` URL of the worker helper binary
- `SYNC_BUNDLE_FALLBACK` optional fallback URL for the helper binary
