# Sync notes — production gateway source, 2026-12-08

Branch `sync/prod-20261208`, based on `main` (`f95c5ab`).
This commit overlays the 16 live Python modules from `/opt/kivastep-prod`
on xiaomo-main, as running in production on 2026-12-08 (gateway live
deploy 16:46 Beijing, SHA `b84fd93e…`).

## What is included

All live modules (SHA-256, first 8 hex):

- `gateway.py` `b84fd93e` — panel, routes, probe, drawer, status filter,
  reasoning effort, peak-exempt pricing, client column
- `ledger.py` `5ce27ca4` — ledger, key encryption, rotation carry
- `stepfun_adapter.py` `5a29cb89` — Step Plan pricing, frame observer
- `messages_usage.py` `8db61404` — Messages observer narrow fix
- `panel_analytics.py` `a16c36d5`
- `model_catalog_view.py` `9031196a`
- `asr_adapter.py` `06d27ade` — stepaudio-2.5-asr
- `tts_adapter.py` `06df8ff6` — stepaudio-2.5-tts
- `audio_chat.py` `94bc7104` — stepaudio-2.5-chat (test member only)
- `realtime_ws.py` `c464ccf6`, `realtime_route.py` `867054cc`,
  `realtime_usage.py` `a6342deb` — stepaudio-2.5-realtime, live
- `media_validation.py` `8d1db3a4` — media pre-validation
- `auto_dispose_unknown.py` `42ce041a` — probe-authoritative auto-dispose
- `check_subscription.py` `354665ea` — remaining-credits check (disabled)
- `test_stepfun_adapter.py` `36bb8014`

Notable production behaviour covered since `main`: realtime audio live,
110 s non-stream hard deadline, 100 s first-event timeout, reasoning
effort (`default` label) + request drawer, status filter, peak-exempt
flat pricing, Key budget/rotation/encryption, client-disconnect
two-track settlement, probe-authoritative unknown handling.

## What is NOT included

- Secrets, keys, passwords, databases: upstream key
  (`/etc/kivastep-prod/stepfun.key`), key-encryption key, admin
  password, `state.sqlite`. The code only references their paths.
- Homepage re-layout rounds 9–11 (upstream cards to the dashboard,
  Anthropic SDK URL): implemented locally and previewed, but NOT
  deployed as of 2026-12-08, so not part of this sync.
- `mock.py` and the local-dev READMEs are kept from `main` untouched.
