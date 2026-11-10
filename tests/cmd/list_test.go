package cmd_test

import (
	"strings"
	"testing"

	"binlog-explorer/tests/fixtures"
)

func TestCLIPageCursorDetailAndTypedKeyFilter(t *testing.T) {
	path, _ := fixtures.KeyIndex(t)
	cfg := commandConfig(t, path, nil)
	first, err := runCommand(t, cfg, "list", "--source-id", "source", "--page-size", "1")
	if err != nil || !strings.Contains(first, "id:1  UPDATE  source.compound") {
		t.Fatalf("first page: %s %v", first, err)
	}
	cursor := ""
	for _, line := range strings.Split(first, "\n") {
		if strings.HasPrefix(line, "Next cursor: ") {
			cursor = strings.TrimPrefix(line, "Next cursor: ")
		}
	}
	if cursor == "" {
		t.Fatal("missing continuation cursor")
	}
	next, err := runCommand(t, cfg, "list", "--source-id", "source", "--page-size", "1", "--cursor", cursor)
	if err != nil || !strings.Contains(next, "id:2  UPDATE  source.single") || strings.Contains(next, "source.compound") {
		t.Fatalf("cursor page: %s %v", next, err)
	}
	detail, err := runCommand(t, cfg, "list", "--source-id", "source", "--event-id", "1")
	if err != nil || !strings.Contains(detail, "unchanged 世界") || !strings.Contains(detail, "18446744073709551615") {
		t.Fatalf("detail: %s %v", detail, err)
	}
	// Key output must round-trip through the public CLI without losing the
	// UINT64 value, charset or before/after composite-key components.
	for _, image := range []string{"before", "after"} {
		prefix := "Key " + image + " (use --key): "
		copiedKey := ""
		for _, line := range strings.Split(detail, "\n") {
			if strings.HasPrefix(line, prefix) {
				copiedKey = strings.TrimPrefix(line, prefix)
			}
		}
		if copiedKey == "" {
			t.Fatalf("missing copyable %s key: %s", image, detail)
		}
		result, err := runCommand(t, cfg, "list", "--source-id", "source", "--key", copiedKey, "--page-size", "50")
		if err != nil || !strings.Contains(result, "id:1  UPDATE  source.compound") || strings.Contains(result, "id:2  UPDATE") {
			t.Fatalf("copied %s key: %s %v", image, result, err)
		}
	}
	for _, pk := range []string{"9007199254740992", "9007199254740993"} {
		result, err := runCommand(t, cfg, "list", "--source-id", "source", "--pk", pk)
		if err != nil || !strings.Contains(result, "id:2") || strings.Contains(result, "id:1") {
			t.Fatalf("before/after key: %s %v", result, err)
		}
	}
	result, err := runCommand(t, cfg, "list", "--source-id", "source", "--key", `{"code":{"type":"unsigned","value":"18446744073709551615"},"part":{"type":"text","value":"B","charset":"utf8mb4"}}`)
	if err != nil || !strings.Contains(result, "id:1") || strings.Contains(result, "id:2") {
		t.Fatalf("typed composite key: %s %v", result, err)
	}
	if result, err := runCommand(t, cfg, "list", "--source-id", "source", "--table", "single", "--cursor", cursor); err == nil {
		t.Fatalf("changed cursor filter accepted: %s", result)
	}
	for _, args := range [][]string{{"--page-size", "201"}, {"--limit", "-1"}, {"--pk", "1", "--key", "{}"}} {
		if result, err := runCommand(t, cfg, append([]string{"list"}, args...)...); err == nil {
			t.Fatalf("invalid arguments accepted: %s", result)
		}
	}
}
