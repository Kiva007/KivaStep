// Package asr implements a mock-only Step Plan speech recognition slice.
package asr

import (
	"bytes"
	"encoding/base64"
	"encoding/json"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const (
	Model = "stepaudio-2.5-asr"
	Route = "/v1/audio/asr/sse"
	StepPlanPath = "/step_plan" + Route
	rate = 16000
	maxPCM = rate * 2 * 60
	maxBase64 = (maxPCM + 2) / 3 * 4
	maxBody = maxBase64 + 4096
	creditsPerSecond = 125
)

type request struct {
	wire []byte
	samples, seconds, credits int64
}

type fields map[string]json.RawMessage

func exact(in json.RawMessage, required, optional []string) (fields, bool) {
	var obj fields
	if json.Unmarshal(in, &obj) != nil || obj == nil || len(obj) < len(required) || len(obj) > len(required)+len(optional) {
		return nil, false
	}
	found := 0
	for _, key := range required {
		if _, ok := obj[key]; !ok {
			return nil, false
		}
		found++
	}
	for _, key := range optional {
		if _, ok := obj[key]; ok {
			found++
		}
	}
	return obj, found == len(obj)
}

func asString(raw json.RawMessage) (string, bool) {
	var s string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &s) != nil {
		return "", false
	}
	return s, true
}

func makeRequest(raw []byte) (request, string) {
	var out request
	clean, err := chat.CanonicalPythonObject(raw)
	if err != nil {
		return out, "invalid_json"
	}
	root, ok := exact(clean, []string{"audio"}, nil)
	if !ok {
		return out, "asr_invalid_request"
	}
	audio, ok := exact(root["audio"], []string{"data", "input"}, nil)
	if !ok {
		return out, "asr_invalid_request"
	}
	input, ok := exact(audio["input"], []string{"format", "transcription"}, nil)
	if !ok {
		return out, "asr_invalid_request"
	}
	format, ok := exact(input["format"], []string{"type", "codec", "rate", "bits", "channel"}, nil)
	kind, _ := asString(format["type"])
	codec, _ := asString(format["codec"])
	if !ok || kind != "pcm" || codec != "pcm_s16le" ||
		!bytes.Equal(format["rate"], []byte("16000")) || !bytes.Equal(format["bits"], []byte("16")) ||
		!bytes.Equal(format["channel"], []byte("1")) {
		return out, "asr_format_unsupported"
	}
	tr, ok := exact(input["transcription"], []string{"model"}, []string{"language"})
	model, _ := asString(tr["model"])
	if !ok || model != Model {
		return out, "asr_model_unsupported"
	}
	language := "zh"
	if raw, exists := tr["language"]; exists {
		language, _ = asString(raw)
	}
	if language != "zh" && language != "en" {
		return out, "asr_language_unsupported"
	}
	encoded, ok := asString(audio["data"])
	if !ok || len(encoded) == 0 || len(encoded) > maxBase64 {
		return out, "asr_invalid_audio"
	}
	pcm, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(pcm) < 2 || len(pcm) > maxPCM || len(pcm)%2 != 0 ||
		base64.StdEncoding.EncodeToString(pcm) != encoded {
		return out, "asr_invalid_audio"
	}
	out.samples = int64(len(pcm) / 2)
	out.seconds = (out.samples + rate - 1) / rate
	out.credits = out.seconds * creditsPerSecond
	var wire bytes.Buffer
	wire.Grow(len(encoded) + 180)
	wire.WriteString("{\"audio\":{\"data\":\"")
	wire.WriteString(encoded)
	wire.WriteString("\",\"input\":{\"format\":{\"type\":\"pcm\",\"codec\":\"pcm_s16le\",\"rate\":16000,\"bits\":16,\"channel\":1},\"transcription\":{\"model\":\"")
	wire.WriteString(Model)
	wire.WriteString("\",\"language\":\"")
	wire.WriteString(language)
	wire.WriteString("\"}}}}")
	out.wire = wire.Bytes()
	return out, ""
}
