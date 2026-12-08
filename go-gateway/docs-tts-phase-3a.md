# Phase 3A: TTS upstream transport, isolated candidate only

Based on a936f4b3943c95f38fabe2127ad0b25990a12da8. The injectable fixture
gate is separate and default off, and has no production CLI/env selector.
The live worker does not advertise v6. Only the synthetic test binary
offers its distinct v6 handshake. Do not replace the Phase 1 live artifact
with this branch or call the official service for acceptance without the
separate rollout review. No audio-chat or Realtime changes.

## Wire and settlement

- Target is exactly https://api.stepfun.com/step_plan/v1/audio/speech,
  verified TLS hostname/system roots, one POST, no proxy, redirects,
  retries, or direct-pay fallback. Tests pin a trusted mock CA on loopback.
  Per-request resolved provider Key and already prepared body bytes are
  sent only after same-UID private Unix and a matching v6 handshake. The
  synthetic binary's marker cannot elicit real v6 credentials.
- Python still validates member, schema/language/voice, 64KiB inbound and
  eligible Han characters, and reserves the whole 580 Credits per Han
  character (up to 1,000, never the Chat hold cap). Go sends the **exact**
  bytes of the prepared JSON; it does not reconstruct or reinterpret it.
  It passes private HTTP status and length/media metadata first, waits for
  the existing Python validator to authorize reading audio, and offers
  at most one bounded complete binary response (8MiB). Python's existing
  read_mp3 remains the policy: status 200, supported MIME, optional exact
  declared length, bounded content and minimum length/magic. It does not
  decode and validate every MP3 frame; this patch does not claim to do so.
- Only after complete acceptable audio does Python settle once, before
  publishing exact bytes with canonical audio/mpeg and Content-Length.
  Explicit HTTP 402/other 4xx/5xx release; only generic error goes to the
  client, never upstream error bodies. Bad official Key is released before
  dispatch. Unsupported, missing, truncated or ambiguous audio/IPC/timeout
  remains unknown, with the existing hold. No auto-dispose changes.
- Existing 15-second socket inactivity applies across header and body
  reads, not a whole-request duration. V6 has empty private heartbeat
  records to detect an absent worker without silently reintroducing a
  shorter absolute deadline for slow, legitimate progression. These
  are never published and contain no body, event, credential or state.
- A client disconnect while waiting for fully buffered TTS is not proof
  generation stopped. Like the current Python route, an upstream completion
  can settle despite such disconnect; a truncated response still remains
  unknown. A write failure after valid completion cannot undo settlement.
  A worker death after dispatch stays unknown and is never replayed.

## Explicit malformed HTTP framing differences

| Fixture | Existing Python | Candidate Go + Python |
|---|---|---|
| 200 with valid MP3 and two conflicting Content-Length headers | HTTP 200, settles 2,900 from first length | HTTP 502, unknown/tts_incomplete_audio, no charge |
| Invalid HTTP/1.0 with Transfer-Encoding: chunked | Python accepts binary chunks; settles 2,900 | HTTP 502, unknown/tts_invalid_audio, no charge |
| Valid HTTP/1.1 chunked, missing final chunk | HTTP 502, unknown/tts_incomplete_audio | Same |
| Valid HTTP/1.1 chunked and an inconsistent declared length | HTTP 502, unknown/tts_incomplete_audio | Same (raw declared length retained separately) |

The first two rows are conservative deviations, not parity; do not
enable live v6 before transport owner reviews them. Raw headers are
separately bounded to at most 100 headers, 64KiB per line and 1MiB overall,
so unusual over-cap HTTP response headers may fail sooner than legacy.
The validated audio bound and accounting rules stay unchanged.

## Evidence and commands

The fixture includes a decodable 410-byte MP3 synthesized offline from a
0.12s 440Hz tone. The direct and Go paths match the original exact
SHA-256 43fbda66e87d48c4e85f6ca99fbb258e3ae9070dbed3eb46b9f615b0fa033db7
at request closure, with identical response type and length and a single
2,900-Credit settlement (five characters). In the scaled inactivity test,
0.17s gaps are legal against 0.30s idle, so header/body paths both continue
past 0.45s overall. This is not a claim about public-edge timeouts.

Linux target isolated native Unix test:

    (cd go-gateway && go test -c -o /tmp/kivastep-go-tts-fixture ./chat)
    KIVASTEP_TEST_GO_TTS_FIXTURE=/tmp/kivastep-go-tts-fixture \
      python -m unittest -v test_go_tts_worker

Sandbox-only TCP fixture mode exercises the same IPC and temporary SQLite
ledger, not native Unix permissions or target service/HTTPS edge:

    KIVASTEP_TEST_GO_WORKER=/tmp/kivastep-go-tts-fixture KIVASTEP_TEST_GO_IPC=tcp-fixture \
      python -m unittest discover -v

Native Unix, service isolation and isolated Nginx remain separate gates.
No real inference, credential, production database or billable replay.
