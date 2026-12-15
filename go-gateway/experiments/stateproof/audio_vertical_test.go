package stateproof

import (
	"context"
	"crypto/x509"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kiva007/KivaStep/go-gateway/audio/asr"
	"github.com/Kiva007/KivaStep/go-gateway/audio/tts"
	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const (
	audioRowID = "synthetic-audio-persistent-row"
	audioFixtureKey = "ksm_fixture_b"
	audioUpstreamKey = "synthetic-sqlite-audio-upstream-key"
	audioTTSAudio = "ID3synthetic-audio-only"
	audioASRDelta = "event: transcript.text.delta\ndata: {\"type\":\"transcript.text.delta\",\"delta\":\"fixture\"}\n\n"
	audioASRDone = "event: transcript.text.done\ndata: {\"type\":\"transcript.text.done\",\"text\":\"fixture\"}\n\n"
)

type audioStored struct {
	model, status string
	reserved, cacheRows int64
	consumed, input, output sql.NullInt64
	credits sql.NullFloat64
	reason, timing sql.NullString
}

func readAudioStored(l *ledger) (audioStored, error) {
	var row audioStored
	err := l.db.QueryRowContext(context.Background(), `SELECT model,status,reserved,consumed,prompt_tokens,
completion_tokens,credits,settle_reason,timing_json,
(SELECT COUNT(*) FROM request_cache c WHERE c.request_id=r.id)
FROM requests r WHERE id=?`, audioRowID).Scan(&row.model, &row.status,
		&row.reserved, &row.consumed, &row.input, &row.output, &row.credits, &row.reason, &row.timing, &row.cacheRows)
	return row, err
}

func audioSeed(t *testing.T, budget int64) (*ledger, *ledger) {
	t.Helper()
	l, dir := fixture(t)
	l.newID = func() (string, error) { return audioRowID, nil }
	ctx := context.Background()
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "UPDATE members SET budget=? WHERE id='member-a'", budget); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	witness, err := openSynthetic(ctx, dir, defaultBusy, l.now)
	if err != nil {
		t.Fatal(err)
	}
	return l, witness
}

type audioCommitLost struct {
	audioAdmission
	asrFinishes, ttsFinishes atomic.Int64
	lost bool
}

func (a *audioCommitLost) FinalizeASR(ctx context.Context, id string, r asr.Result) error {
	a.asrFinishes.Add(1)
	err := a.audioAdmission.FinalizeASR(ctx, id, r)
	if a.lost && err == nil {
		return errors.New("synthetic ASR commit acknowledgement lost")
	}
	return err
}

func (a *audioCommitLost) FinalizeTTS(ctx context.Context, id string, r tts.Outcome) error {
	a.ttsFinishes.Add(1)
	err := a.audioAdmission.FinalizeTTS(ctx, id, r)
	if a.lost && err == nil {
		return errors.New("synthetic TTS commit acknowledgement lost")
	}
	return err
}

type audioResponseWitness struct {
	http.ResponseWriter
	route string
	beforeSuccess func()
}

func (w audioResponseWitness) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w audioResponseWitness) WriteHeader(code int) {
	if w.route == tts.Route && code == http.StatusOK {
		w.beforeSuccess()
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w audioResponseWitness) Write(p []byte) (int, error) {
	if w.route == asr.Route && strings.HasPrefix(string(p), "event: transcript.text.done\n") {
		w.beforeSuccess()
	}
	return w.ResponseWriter.Write(p)
}

func audioASRBody(samples int) string {
	return fmt.Sprintf(`{"audio":{"data":"%s","input":{"format":{"type":"pcm","codec":"pcm_s16le","rate":16000,"bits":16,"channel":1},"transcription":{"model":"%s"}}}}`,
		base64.StdEncoding.EncodeToString(make([]byte, samples*2)), asr.Model)
}

func audioTTSBody(chars int) string {
	return fmt.Sprintf(`{"model":"%s","input":"%s","voice":"voice-fixture"}`, tts.Model, strings.Repeat("中", chars))
}

func newAudioSQLiteRouter(t *testing.T, a *audioCommitLost, fail bool) (http.Handler, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if phase, err := readDispatchPhase(r.Context(), a.state.db, audioRowID); err != nil || phase != dispatchSendIntent {
			t.Errorf("audio request reached origin without durable send intent: phase=%s err=%v", phase, err)
		}
		if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+audioUpstreamKey ||
			r.Header.Get("Content-Type") != "application/json" {
			t.Error("audio fixture got unexpected origin request")
			w.WriteHeader(400)
			return
		}
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error("audio fixture could not consume upstream request")
			w.WriteHeader(400)
			return
		}
		switch r.URL.Path {
		case tts.StepPlanPath:
			w.Header().Set("Content-Type", "audio/mpeg")
			if fail {
				w.Header().Set("Content-Length", "100")
				_, _ = io.WriteString(w, "ID3short")
			} else {
				_, _ = io.WriteString(w, audioTTSAudio)
			}
		case asr.StepPlanPath:
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, audioASRDelta)
			if fail {
				_, _ = io.WriteString(w, strings.TrimSuffix(audioASRDone, "\n"))
			} else {
				_, _ = io.WriteString(w, audioASRDone)
			}
		default:
			t.Error("fixture received audio POST outside the fixed routes")
			w.WriteHeader(400)
		}
	}))
	t.Cleanup(origin.Close)
	roots := x509.NewCertPool()
	roots.AddCert(origin.Certificate())
	asrClient, err := asr.NewLoopbackClient(strings.TrimPrefix(origin.URL, "https://"), audioUpstreamKey, roots)
	if err != nil {
		t.Fatal(err)
	}
	ttsClient, err := tts.NewLocalClient(origin.URL, roots)
	if err != nil {
		t.Fatal(err)
	}
	mux, slots := http.NewServeMux(), &chat.Slots{}
	mux.Handle(asr.Route, &asr.Handler{Admission:a, Client:asrClient, Slots:slots})
	mux.Handle(tts.Route, &tts.Handler{Ledger:a, Client:ttsClient, Slots:slots,
		LoadKey:func(context.Context) string { return audioUpstreamKey }})
	return mux, &calls
}

func audioSQLitePOST(t *testing.T, serverURL, route, token, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, serverURL+route, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := (&http.Client{Timeout: 8*time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	p, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(p)
}

func TestSyntheticAudioSQLiteChargesBeforeSuccess(t *testing.T) {
	for _, tc := range []struct {
		name, route, model, reason, body, success, timing string
		hold int64
	}{
		{"tts_full_hold", tts.Route, tts.Model, "tts_complete", audioTTSBody(1000), audioTTSAudio, `{"tts_chars":1000}`, 580000},
		{"asr_rounded_hold", asr.Route, asr.Model, "asr_complete", audioASRBody(112001), "event: transcript.text.done\n", `{"asr_samples":112001,"asr_seconds_billed":8}`, 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, lost := range []bool{false, true} {
				l, witness := audioSeed(t, tc.hold+10) // existing fixture uses 10 Credits
				a := &audioCommitLost{audioAdmission: audioAdmission{l}, lost:lost}
				h, calls := newAudioSQLiteRouter(t, a, false)
				var witnessed atomic.Int64
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					h.ServeHTTP(audioResponseWitness{w, tc.route, func(){
						witnessed.Add(1)
						row, err := readAudioStored(witness)
						if err != nil || row.status != "settled" || !row.consumed.Valid || row.consumed.Int64 != tc.hold {
							t.Errorf("audio success sent before durable debit: status=%s consumed=%v err=%v", row.status, row.consumed, err)
						}
					}}, r)
				}))
				t.Cleanup(server.Close)
				code, reply := audioSQLitePOST(t, server.URL, tc.route, audioFixtureKey, tc.body)
				wantCode := http.StatusOK
				wantWitness := int64(1)
				if lost {
					wantWitness = 0
					if tc.route == tts.Route {
						wantCode = http.StatusServiceUnavailable
					}
				}
				if code != wantCode || strings.Contains(reply, tc.success) == lost ||
					calls.Load() != 1 || a.asrFinishes.Load()+a.ttsFinishes.Load() != 1 || witnessed.Load() != wantWitness {
					t.Fatalf("audio completion lost=%t status=%d calls=%d witnessed=%d finishes=%d", lost, code, calls.Load(), witnessed.Load(),
						a.asrFinishes.Load()+a.ttsFinishes.Load())
				}
				row, err := readAudioStored(witness)
				if err != nil || row.model != tc.model || row.reserved != tc.hold || row.status != "settled" ||
					!row.consumed.Valid || row.consumed.Int64 != tc.hold || !row.credits.Valid || row.credits.Float64 != float64(tc.hold) ||
					row.input.Valid || row.output.Valid || row.cacheRows != 0 ||
					!row.reason.Valid || row.reason.String != tc.reason || !row.timing.Valid || row.timing.String != tc.timing {
					t.Fatalf("audio final row mismatch: %+v err=%v", row, err)
				}
				if phase, err := readDispatchPhase(context.Background(), witness.db, audioRowID); err != nil || phase != dispatchFinalized {
					t.Fatalf("terminal state not finalized: phase=%s err=%v", phase, err)
				}
				if tc.route == tts.Route {
					q := int64(580)
					err = (audioAdmission{l}).FinalizeTTS(context.Background(), audioRowID,
						tts.Outcome{Status:"settled", Reason:"tts_complete", Chars:1, Consumed:&q})
				} else {
					q := int64(125)
					err = (audioAdmission{l}).FinalizeASR(context.Background(), audioRowID,
						asr.Result{Status:"settled", Reason:"asr_complete", Samples:1, SecondsBilled:1, Consumed:&q, Credits:&q})
				}
				if !errors.Is(err, errAudioNotInflight) {
					t.Fatalf("repeat audio finalize did not recognize committed row: %v", err)
				}
				again, err := readAudioStored(witness)
				if err != nil || again != row || calls.Load() != 1 {
					t.Fatalf("repeat audio finalize changed durable state: %+v err=%v", again, err)
				}
			}
		})
	}
}

func TestSyntheticAudioSQLiteRejectsAndKeepsUntrustedUnknown(t *testing.T) {
	for _, tc := range []struct {
		name, route, body, success string
		hold int64
		truncatedHTTP int
	}{
		{"tts", tts.Route, audioTTSBody(5), audioTTSAudio, 2900, http.StatusBadGateway},
		{"asr", asr.Route, audioASRBody(112000), "event: transcript.text.done\n", 875, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T){
			l, witness := audioSeed(t, 10) // zero remaining after existing fixture debit
			holder := &audioCommitLost{audioAdmission:audioAdmission{l}}
			mux, calls := newAudioSQLiteRouter(t, holder, false)
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)
			for _, reject := range []struct { key, body string; code int }{
				{"ksm_invalid_fixture", tc.body, 401},
				{audioFixtureKey, "{", 400},
				{audioFixtureKey, tc.body, 429},
			} {
				if code, _ := audioSQLitePOST(t, server.URL, tc.route, reject.key, reject.body); code != reject.code {
					t.Fatalf("audio early rejection status=%d want=%d", code, reject.code)
				}
			}
			if _, err := readAudioStored(witness); !errors.Is(err, sql.ErrNoRows) || calls.Load() != 0 ||
				holder.asrFinishes.Load()+holder.ttsFinishes.Load() != 0 {
				t.Fatalf("audio rejected requests had effects: upstream=%d err=%v", calls.Load(), err)
			}

			l, witness = audioSeed(t, tc.hold+10)
			holder = &audioCommitLost{audioAdmission:audioAdmission{l}}
			mux, calls = newAudioSQLiteRouter(t, holder, true)
			broken := httptest.NewServer(mux)
			t.Cleanup(broken.Close)
			code, reply := audioSQLitePOST(t, broken.URL, tc.route, audioFixtureKey, tc.body)
			if code != tc.truncatedHTTP || strings.Contains(reply, tc.success) || calls.Load() != 1 ||
				holder.asrFinishes.Load()+holder.ttsFinishes.Load() != 1 {
				t.Fatalf("truncated audio status=%d calls=%d", code, calls.Load())
			}
			row, err := readAudioStored(witness)
			if err != nil || row.status != "unknown" || row.reserved != tc.hold || row.consumed.Valid ||
				row.credits.Valid || !row.reason.Valid || !row.timing.Valid {
				t.Fatalf("truncated audio did not remain uncharged unknown: %+v err=%v", row, err)
			}
		})
	}
}

func TestSyntheticAudioSQLiteArmFailureDoesNotSend(t *testing.T) {
	for _, tc := range []struct{ route, body string }{
		{tts.Route, audioTTSBody(1)},
		{asr.Route, audioASRBody(1)},
	} {
		t.Run(tc.route, func(t *testing.T) {
			ctx := context.Background()
			l, witness := audioSeed(t, 10000)
			tx, err := l.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := tx.ExecContext(ctx, createDispatchTable); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, `CREATE TRIGGER fixture_reject_audio_arm
BEFORE UPDATE OF phase ON go_dispatch
WHEN NEW.phase='send_intent' BEGIN SELECT RAISE(ABORT, 'fixture arm failed'); END`); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			a := &audioCommitLost{audioAdmission: audioAdmission{l}}
			h, calls := newAudioSQLiteRouter(t, a, false)
			server := httptest.NewServer(h)
			defer server.Close()
			if code, _ := audioSQLitePOST(t, server.URL, tc.route, audioFixtureKey, tc.body); code != http.StatusServiceUnavailable || calls.Load() != 0 {
				t.Fatalf("arm failure sent a request: HTTP=%d posts=%d", code, calls.Load())
			}
			row, err := readAudioStored(witness)
			phase, phaseErr := readDispatchPhase(ctx, witness.db, audioRowID)
			if err != nil || phaseErr != nil || row.status != "inflight" || row.consumed.Valid || phase != dispatchReserved ||
				a.asrFinishes.Load()+a.ttsFinishes.Load() != 0 {
				t.Fatalf("failed arm did not preserve an unspent reserve: status=%s phase=%s error=%v phaseError=%v", row.status, phase, err, phaseErr)
			}
		})
	}
}
