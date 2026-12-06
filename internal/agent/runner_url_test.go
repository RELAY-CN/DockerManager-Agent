package agent

import (
	"strings"
	"testing"
)

func TestManagerURLIsAnOrigin(t *testing.T) {
	for _, address := range []string{"https://manager.example/a", "https://manager.example?", "https://manager.example#", "https://:8443", "http://manager.example", "https://user@manager.example"} {
		if _, err := NewRunner(address, strings.Repeat("t", 32), nil); err == nil {
			t.Errorf("expected rejection of %q", address)
		}
	}
	runner, err := NewRunner("https://manager.example/", strings.Repeat("t", 32), nil)
	if err != nil || runner.url != "https://manager.example" {
		t.Fatalf("expected normalized origin, got %v %v", runner, err)
	}
}
