package messages

import (
	"bytes"
	"encoding/json"
	"regexp"

	"github.com/Kiva007/KivaStep/go-gateway/chat"
)

const (
	maxBodyBytes      = 16 << 20
	maxOutputLimit    = 1_000_000_000_000
	defaultOutput     = 32_000
	maxHoldCredits    = 200_000
)

type tariff struct{ input, read, output int64 } // exact hundredths of a Credit

func messagesPrice(model string) (tariff, bool) {
	// Production Messages uses Step Plan peak exemption. Cache creation
	// is unpriced even when its token count is known.
	switch model {
	case "step-5":
		return tariff{700, 70, 2000}, true
	case "step-3.7-flash":
		return tariff{135, 27, 810}, true
	default:
		return tariff{}, false
	}
}

type prepared struct {
	model  string
	body   []byte
	hold   int64
	price  tariff
	stream bool
}

var functionName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func array(raw []byte) ([]json.RawMessage, bool) {
	var list []json.RawMessage
	if len(raw) == 0 || raw[0] != '[' || json.Unmarshal(raw, &list) != nil {
		return nil, false
	}
	return list, true
}

func isString(raw []byte) bool {
	return len(raw) != 0 && raw[0] == '"'
}

func blockList(raw []byte) ([]json.RawMessage, bool) {
	list, ok := array(raw)
	if !ok {
		return nil, false
	}
	for _, rawBlock := range list {
		block, ok := jsonObject(rawBlock)
		if !ok || !isString(block["type"]) {
			return nil, false
		}
	}
	return list, true
}

func mediaOutOfScope(blocks []json.RawMessage, nested bool) string {
	for _, raw := range blocks {
		block, _ := jsonObject(raw)
		switch stringValue(block["type"]) {
		case "image":
			return "media_outside_demo_scope"
		case "video":
			return "media_protocol_unsupported"
		case "tool_result":
			if nested {
				children, _ := array(block["content"])
				if reason := mediaOutOfScope(children, false); reason != "" {
					return reason
				}
			}
		}
	}
	return ""
}

// prepareRequest uses the native Messages request object as both the byte
// meter and the upstream body. Do not add Chat's stream_options/default
// max_tokens or reinterpret unrecognized extension values.
func prepareRequest(raw []byte, caps map[string]int64, allowNonstream bool) (prepared, chat.Reject) {
	body, err := chat.CanonicalPythonObject(raw)
	if err != nil {
		return prepared{}, chat.Reject{Status: 400, Code: "invalid_json"}
	}
	m, _ := jsonObject(body)
	model := stringValue(m["model"])
	price, ok := messagesPrice(model)
	if !ok {
		return prepared{}, chat.Reject{Status: 400, Code: "unsupported_model"}
	}
	messages, ok := array(m["messages"])
	if !ok || len(messages) == 0 {
		return prepared{}, chat.Reject{Status: 400, Code: "invalid_messages"}
	}
	var messageBlocks [][]json.RawMessage
	for _, rawMessage := range messages {
		msg, ok := jsonObject(rawMessage)
		if !ok || !isString(msg["role"]) {
			return prepared{}, chat.Reject{Status: 400, Code: "invalid_messages"}
		}
		if !isString(msg["content"]) {
			list, ok := blockList(msg["content"])
			if !ok {
				return prepared{}, chat.Reject{Status: 400, Code: "invalid_messages"}
			}
			messageBlocks = append(messageBlocks, list)
		}
	}
	var systemBlocks []json.RawMessage
	if sys, present := m["system"]; present && !isString(sys) {
		systemBlocks, ok = blockList(sys)
		if !ok {
			return prepared{}, chat.Reject{Status: 400, Code: "invalid_system"}
		}
	}
	stream := m["stream"]
	if stream != nil && !bytes.Equal(stream, []byte("true")) && !bytes.Equal(stream, []byte("false")) {
		return prepared{}, chat.Reject{Status: 400, Code: "invalid_stream_option"}
	}
	toolCount := 0
	if rawTools, present := m["tools"]; present {
		tools, ok := array(rawTools)
		if !ok {
			return prepared{}, chat.Reject{Status: 400, Code: "invalid_tools"}
		}
		for _, raw := range tools {
			tool, ok := jsonObject(raw)
			if !ok || !functionName.MatchString(stringValue(tool["name"])) {
				return prepared{}, chat.Reject{Status: 400, Code: "invalid_tools"}
			}
		}
		toolCount = len(tools)
	}
	n := caps[model]
	if rawLimit, present := m["max_tokens"]; present {
		n = 0
		if !bytes.Equal(rawLimit, []byte("null")) {
			if json.Unmarshal(rawLimit, &n) != nil || n < 1 || n > maxOutputLimit {
				return prepared{}, chat.Reject{Status: 400, Code: "invalid_output_limit"}
			}
		}
	} else if n < 0 || n > maxOutputLimit {
		return prepared{}, chat.Reject{Status: 503, Code: "invalid_output_limit_configuration"}
	}
	if n == 0 {
		n = defaultOutput
	}
	for _, list := range messageBlocks {
		if reason := mediaOutOfScope(list, true); reason != "" {
			return prepared{}, chat.Reject{Status: 400, Code: reason}
		}
	}
	if reason := mediaOutOfScope(systemBlocks, true); reason != "" {
		return prepared{}, chat.Reject{Status: 400, Code: reason}
	}
	streamed := bytes.Equal(stream, []byte("true"))
	if !streamed && !allowNonstream {
		return prepared{}, chat.Reject{Status: 400, Code: "nonstream_outside_demo_scope"}
	}
	input := int64(len(body)) + 64 + 16*int64(len(messages)+toolCount)
	hold := min(maxHoldCredits, max(1, (input*price.input+n*price.output+99)/100))
	return prepared{model: model, body: body, hold: hold, price: price, stream: streamed}, chat.Reject{}
}
