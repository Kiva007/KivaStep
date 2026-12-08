# Phase 3C: Audio Chat transport (isolation only)

Base: Phase 3B code at `bf0d157`. This phase adds no deployment option, feature
env var, production capability or public route. The public member endpoint and
Step Plan Audio Chat gray list still run exactly as before when no test injects
this candidate. Regular Chat v2/v3 and Audio Chat v8 are distinct operations.

## Contract

* The existing Python gateway continues auth, concurrency, gray-member check
  (`KIVASTEP_AUDIO_CHAT_MEMBERS`), media admission, reservation, one resolved
  upstream credential, quota probes, usage observation, and one settlement
  before sending the public response. The Go worker never opens SQLite,
  calculates a price, or receives a member Key. No change to reconciliation.
* Python still validates actual MP3 frame headers, MP3/Base64, the combined
  60-second and 4,000,000-Base64-character limits, explicit output-limit field
  and text-only nonstreaming. Audio admission rate, held Credits, peak-exempt
  pricing, normal cache/usage rules, and route error bodies remain in Python.
* The fixture constructor adds an independent member and operator-marker test
  gate after Audio Chat's gray-list check. `audio_chat/v8` negotiates explicitly
  before START. Both sides require one of two named mock credentials. For the
  fixture, only a verified loopback HTTPS origin can be configured. The shared
  transport's non-test origin is pinned to `https://api.stepfun.com` and
  `/step_plan/v1/chat/completions`; the live worker does not negotiate v8 at all.
  Any post-selection failure stays on the selected path. No fallback to
  Python, /v1, another model, redirect, environment proxy, or retry.
* Request bytes are produced once by Python using the existing `_open` JSON
  settings, including item order, separators and ASCII escapes; the IPC
  envelope appends those bytes directly and Go forwards the JSON raw message.
  Admission may normalize `max_completion_tokens` to `max_tokens`; the public
  caller's whitespace is not the upstream representation. The 16 MiB public
  input limit and bounded, 1 MiB success-body reader are unchanged.
* Reuses the nonstreaming 110-second upstream hard deadline across TCP, TLS,
  uploads, headers, and body. Private IPC header metadata does not commit
  any public headers or credit settlement. IPC close cancels a blocked Go
  origin; a disappearing HTTP client is detected on response write as in
  the current Python nonstream path, not by concurrently reading its socket.
  A fully received, valid response already settled when that write fails
  remains settled once.

## Fixed fixture outcomes

Gold usage input 143, output 7, cache 0 settles 2,083. Input 143, output 7,
cache 16 settles 1,923. Valid `finish_reason: null` is normal and does not
prevent settlement. For nonzero input an omitted cache counter cannot settle,
unlike explicit zero; zero input can settle (zero cache inferred by the
existing Python quote policy). Conflicting explicit readings or non-additive
total remain invalid; no usage remains unknown. Current Python accepts a
present `max_completion_tokens: null` (or `max_tokens: null`) and drops it
on forwarding, using its legacy reservation estimate. This is a policy gap,
not an upstream limit assertion; the migration intentionally does not change
it. Omitted, conflicting or invalid limit fields otherwise retain existing
rejections. The 60.000s frame fixture is accepted and 60.024s is rejected.
Only one origin request and one bounded response and ledger row are allowed;
a concatenated duplicate JSON object does not debit.

Recognized 402/429/500 statuses release and preserve status and safe error
bytes; 307 releases, returning 502 with no secondary request. Slow headers or
body below the deadline succeed; either can exhaust it and produce 502
`unknown/upstream_timeout` without inferred usage. An invalid JSON object,
truncation, oversized entity or wrong IPC version cannot settle.

### Known difference, not parity

Inherited from v3: Python `http.client.read(amt)` can accept a valid JSON
prefix when the server closed early relative to declared Content-Length. The
fixture shows legacy 200 / `settled, complete_usage, 2083`; Go exposes no
partial JSON to Python and returns 502 /
`unknown, upstream_bad_response, no debit`. This tighter framing is not
signed off for live rollout. As v3, Go also redacts a reflected upstream
credential in error bytes and does not follow redirects. TLS/HTTP stack
defaults or malformed-server tolerance need host review; mock results do not
imply public or official endpoint verification.

## Reproduce

```sh
(cd go-gateway && go test -race -count=2 ./... && go vet ./... && go test -c -o /tmp/ks-audiochat-wire ./chat)
KIVASTEP_TEST_GO_AUDIO_CHAT_FIXTURE=/tmp/ks-audiochat-wire \
    python -W error::ResourceWarning -m unittest -v test_go_audio_chat_worker
```

That command is for the isolation host, using a same-UID private Unix socket.
The managed coding sandbox used `KIVASTEP_TEST_GO_WORKER=/tmp/ks-audiochat-wire
KIVASTEP_TEST_GO_IPC=tcp-fixture` with full Python discovery and the same
loopback mock TLS target: this proves the protocol/transport/integration but
not deploy-host UDS, systemd, Nginx or live usage. The switch to test TCP is
test code only. No live or paid request was made.
