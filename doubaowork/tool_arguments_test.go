package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func writeFileArgs(size int) string {
	const prefix, suffix = `{"path":"file.txt","content":"`, `\n末尾"}`
	n := size - len(prefix) - len(suffix)
	return prefix + strings.Repeat("文", n/len("文")) + strings.Repeat("x", n%len("文")) + suffix
}

func writeFileCall(args string) chatToolCall {
	call := chatToolCall{ID: "call_write", Type: "function"}
	call.Function.Name = "write_file"
	call.Function.Arguments = args
	return call
}

func writeFileHistory(args string) []normalizedMessage {
	call := writeFileCall(args)
	return []normalizedMessage{
		{Role: "user", Content: "write file"},
		{Role: "assistant", ToolCalls: []chatToolCall{call}},
		{Role: "tool", ToolCallID: call.ID, Content: "ok"},
		{Role: "user", Content: "continue"},
	}
}

func TestWriteFileHistory(t *testing.T) {
	dir := testStore(t)
	if err := configure([]byte("state_dir: " + dir + "\nnative_tools: true\nmax_prompt_kib: 1024\n")); err != nil {
		t.Fatal(err)
	}
	parse := func(msgs []normalizedMessage) (parsedChatRequest, error) {
		t.Helper()
		body, err := json.Marshal(map[string]any{"model": "doubao-auto", "messages": msgs})
		if err != nil {
			t.Fatal(err)
		}
		return parseChatRequest(body)
	}
	for _, size := range []int{40 << 10, 100 << 10, (512 << 10) + 1} {
		args := writeFileArgs(size)
		msgs := writeFileHistory(args)
		if err := validateTurns(msgs, nil, "auto", "", false); err != nil {
			t.Errorf("history (%d bytes): %v", size, err)
			continue
		}
		chat, err := parse(msgs)
		if err != nil {
			t.Errorf("parse (%d bytes): %v", size, err)
			continue
		}
		if !strings.Contains(formatPriorTranscript(chat.Messages[:chat.Current]), args) {
			t.Errorf("replay changed %d-byte arguments", size)
		}
	}
	if _, err := parse(writeFileHistory(writeFileArgs(1 << 20))); err == nil || !strings.Contains(err.Error(), "context_length_exceeded") {
		t.Errorf("expected serialized input limit, got %v", err)
	}
	for _, args := range []string{"", "[]", "null", `"abc"`, `{"a":`, `{} {}`} {
		if err := validateTurns(writeFileHistory(args), nil, "auto", "", false); err == nil {
			t.Errorf("accepted malformed history %q", args)
		}
	}
}

func TestWriteFileOutput(t *testing.T) {
	chat := parsedChatRequest{Functions: map[string][]string{"write_file": {"content"}}}
	check := func(args string, want bool) {
		t.Helper()
		err := chat.checkCalls([]chatToolCall{writeFileCall(args)})
		if (err == nil) != want || (err != nil && (err.Status != 502 || err.Code != "invalid_tool_call")) {
			t.Errorf("checkCalls (%d bytes), want valid=%t, got %v", len(args), want, err)
		}
		quoted, _ := json.Marshal(args)
		for _, raw := range []json.RawMessage{[]byte(args), quoted} {
			if got, ok := normalizeConnectorArguments(raw, nil); ok != want || (ok && got != args) {
				t.Errorf("connector (%d bytes), want valid=%t, got %t", len(args), want, ok)
			}
		}
	}
	check(writeFileArgs(100<<10), true)
	check(writeFileArgs(512<<10), true)
	check(writeFileArgs((512<<10)+1), false)
	for _, args := range []string{
		`{"content":"a","content":"b"}`,
		`{"content":` + strings.Repeat("[", 49) + "0" + strings.Repeat("]", 49) + "}",
	} {
		if err := validateTurns(writeFileHistory(args), nil, "auto", "", false); err != nil {
			t.Errorf("replay rejected syntactically valid object: %v", err)
		}
		check(args, false)
	}
}
