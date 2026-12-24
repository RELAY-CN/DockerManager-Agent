package agent

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func testCredential() string {
	var seed [ed25519.SeedSize]byte
	rand.Read(seed[:])
	return "dm2_" + workloadFixture().NodeID + "_" + hex.EncodeToString(seed[:])
}

func newTestRunner(server *httptest.Server, docker *Docker) (*Runner, error) {
	r, err := NewRunner(server.URL, testCredential(), docker)
	if err == nil {
		r.http.Transport = server.Client().Transport
	}
	return r, err
}

func newTestManager(next http.Handler) *httptest.Server {
	return httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/agent/challenge" {
			w.Header().Set("X-DM-Epoch", strings.Repeat("a", 32))
			return
		}
		parts := strings.Split(r.Header.Get("Authorization"), ":")
		if len(parts) != 5 || !strings.HasPrefix(parts[0], "DM2 ") {
			w.WriteHeader(401)
			return
		}
		w.Header().Set("X-DM-Nonce", parts[3])
		next.ServeHTTP(w, r)
	}))
}

func TestSignedManagerRequestAndRestart(t *testing.T) {
	token := testCredential()
	seed, _ := hex.DecodeString(strings.Split(token, "_")[2])
	public := ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)
	original, restarted := strings.Repeat("a", 32), strings.Repeat("b", 32)
	var calls int
	seen := map[string]bool{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/agent/challenge" {
			if r.Header.Get("Authorization") != "" {
				t.Error("challenge must not carry credentials")
			}
			w.Header().Set("X-DM-Epoch", original)
			return
		}
		calls++
		fields := strings.Split(r.Header.Get("Authorization"), ":")
		if len(fields) != 5 || fields[0] != "DM2 "+workloadFixture().NodeID || seen[fields[3]] {
			t.Error("invalid or repeated authorization")
			w.WriteHeader(401)
			return
		}
		seen[fields[3]] = true
		data, err := io.ReadAll(r.Body)
		if err != nil || string(data) != `{"ready":true}` {
			t.Error("request body lost", err)
		}
		sum := sha256.Sum256(data)
		message := strings.Join([]string{strings.Join(fields[:4], ":"), "POST", "/api/v1/agent/heartbeat?offset=7", "application/json", "", "", hex.EncodeToString(sum[:])}, "\n")
		signature, err := hex.DecodeString(fields[4])
		if err != nil || !ed25519.Verify(public, []byte(message), signature) {
			t.Error("request signature does not match")
		}
		if calls == 1 && fields[1] == original {
			w.Header().Set("X-DM-Epoch", restarted)
			w.WriteHeader(401)
			return
		}
		if fields[1] != restarted {
			t.Error("epoch not updated")
		}
		if calls == 2 {
			w.Header().Set("X-DM-Nonce", fields[3])
		}
		if calls == 4 {
			w.WriteHeader(401)
		}
	}))
	defer server.Close()
	r, err := NewRunner(server.URL, token, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.http.Transport = server.Client().Transport
	call := func() error {
		return r.request(t.Context(), "POST", "/heartbeat?offset=7", map[string]bool{"ready": true}, nil)
	}
	if err := call(); err != nil {
		t.Fatal(err)
	}
	if err := call(); err == nil {
		t.Fatal("response without request nonce was accepted")
	}
	if err := call(); !isManagerStatus(err, 401) {
		t.Fatal("unexpected auth error", err)
	}
	if calls != 4 {
		t.Fatal("unexpected retry count", calls)
	}
}
