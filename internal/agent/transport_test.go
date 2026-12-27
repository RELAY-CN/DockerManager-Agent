package agent

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestManagerTLSVerifiesPeerBeforeSendingRequests(t *testing.T) {
	for _, name := range []string{"trusted", "untrusted", "wrong-host", "expired", "tls11"} {
		t.Run(name, func(t *testing.T) {
			key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			cert := &x509.Certificate{
				SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
				IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, KeyUsage: x509.KeyUsageDigitalSignature,
				ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			}
			if name == "wrong-host" {
				cert.IPAddresses = []net.IP{net.ParseIP("127.0.0.2")}
			}
			if name == "expired" {
				cert.NotAfter = now.Add(-time.Minute)
			}
			der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
			if err != nil {
				t.Fatal(err)
			}
			var requests atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.URL.Path == "/api/v1/agent/challenge" {
					if r.Header.Get("Authorization") != "" {
						t.Error("challenge exposed credentials")
					}
					w.Header().Set("X-DM-Epoch", strings.Repeat("a", 32))
					return
				}
				parts := strings.Split(r.Header.Get("Authorization"), ":")
				if len(parts) != 5 {
					t.Error("missing signed request")
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				w.Header().Set("X-DM-Nonce", parts[3])
			}))
			server.Config.ErrorLog = log.New(io.Discard, "", 0)
			server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
			if name == "tls11" {
				server.TLS.MinVersion, server.TLS.MaxVersion = tls.VersionTLS10, tls.VersionTLS11
			}
			server.StartTLS()
			defer server.Close()
			r, err := NewRunner(server.URL, testCredential(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if name != "untrusted" {
				roots := x509.NewCertPool()
				roots.AddCert(server.Certificate())
				transport := http.DefaultTransport.(*http.Transport).Clone()
				transport.TLSClientConfig = &tls.Config{RootCAs: roots}
				defer transport.CloseIdleConnections()
				r.http.Transport = transport
			}
			err = r.request(t.Context(), "POST", "/heartbeat", map[string]bool{"ready": true}, nil)
			if name == "trusted" {
				if err != nil || requests.Load() != 2 {
					t.Fatalf("trusted TLS request failed: requests=%d err=%v", requests.Load(), err)
				}
			} else if err == nil || requests.Load() != 0 {
				t.Fatalf("invalid TLS peer received HTTP: requests=%d err=%v", requests.Load(), err)
			}
		})
	}
}

func TestManagerRedirectNeverReachesAnotherOrigin(t *testing.T) {
	for _, signed := range []bool{false, true} {
		t.Run(map[bool]string{false: "challenge", true: "signed"}[signed], func(t *testing.T) {
			var requests atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
			}))
			defer target.Close()
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
			}))
			defer server.Close()
			r, err := newTestRunner(server, nil)
			if err != nil {
				t.Fatal(err)
			}
			if signed {
				epoch := strings.Repeat("a", 32)
				r.epoch.Store(&epoch)
			}
			if err = r.request(t.Context(), "POST", "/heartbeat", map[string]bool{"ready": true}, nil); err == nil {
				t.Fatal("manager redirect was accepted")
			}
			if requests.Load() != 0 {
				t.Fatal("redirect sent a request to another origin")
			}
		})
	}
}

func TestManagerRejectsReplayedOrAmbiguousResponseNonce(t *testing.T) {
	for _, duplicate := range []bool{false, true} {
		t.Run(map[bool]string{false: "replayed", true: "duplicate"}[duplicate], func(t *testing.T) {
			var previous string
			var requests atomic.Int32
			server := newTestManager(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if previous == "" {
					previous = w.Header().Get("X-DM-Nonce")
				} else if duplicate {
					w.Header().Add("X-DM-Nonce", w.Header().Get("X-DM-Nonce"))
				} else {
					w.Header().Set("X-DM-Nonce", previous)
				}
			}))
			defer server.Close()
			r, err := newTestRunner(server, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err = r.request(t.Context(), "POST", "/heartbeat", nil, nil); err != nil {
				t.Fatal(err)
			}
			if err = r.request(t.Context(), "POST", "/heartbeat", nil, nil); err == nil {
				t.Fatal("unbound response was accepted")
			}
			if requests.Load() != 2 {
				t.Fatal("response mismatch retried the request")
			}
		})
	}
}
