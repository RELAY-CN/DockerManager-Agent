package agent

import (
	"strings"
	"testing"
)

func TestManagerURLIsAnOrigin(t *testing.T) {
	token := testCredential()
	for _, address := range []string{"https://manager.example/a", "https://manager.example?", "https://manager.example#", "https://:8443", "http://manager.example", "https://user@manager.example", "http://localhost", "http://127.0.0.1"} {
		if _, err := NewRunner(address, token, nil); err == nil {
			t.Errorf("expected rejection of %q", address)
		}
	}
	for _, invalid := range []string{strings.Repeat("t", 64), token[1:], token[:len(token)-1], token + "0", strings.ToUpper(token)} {
		if _, err := NewRunner("https://manager.example", invalid, nil); err == nil {
			t.Error("invalid signing credential accepted")
		}
	}
	runner, err := NewRunner("https://manager.example/", token, nil)
	if err != nil || runner.url != "https://manager.example" {
		t.Fatalf("expected normalized origin, err=%v", err)
	}
}
