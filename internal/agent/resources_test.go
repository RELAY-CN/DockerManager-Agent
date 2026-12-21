package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDockerVersionNegotiation(t *testing.T) {
	for _, tc := range []struct{ maximum, minimum, want string }{
		{"1.41", "1.12", "/v1.41"}, {"1.52", "1.44", "/v1.45"},
		{"1.40", "1.12", ""}, {"1.52", "1.46", ""}, {"invalid", "", ""},
	} {
		t.Run(tc.maximum+"-"+tc.minimum, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/version" {
					t.Errorf("version discovery must be unversioned: %s", r.URL.Path)
				}
				json.NewEncoder(out).Encode(map[string]string{"ApiVersion": tc.maximum, "MinAPIVersion": tc.minimum})
			}))
			defer server.Close()
			d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
			err := d.negotiate(context.Background())
			if (err == nil) != (tc.want != "") || d.api != tc.want {
				t.Fatalf("want %q, got %q %v", tc.want, d.api, err)
			}
		})
	}
}

func TestEngineRequiresEnforceableLimits(t *testing.T) {
	for _, missing := range []string{"", "MemoryLimit", "SwapLimit", "CPUCfsQuota", "PidsLimit"} {
		t.Run(missing, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, _ *http.Request) {
				info := map[string]any{"ID": "engine", "MemoryLimit": true, "SwapLimit": true, "CPUCfsQuota": true, "PidsLimit": true}
				if missing != "" {
					info[missing] = false
				}
				json.NewEncoder(out).Encode(info)
			}))
			defer server.Close()
			d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
			if id, err := d.EngineID(context.Background()); id != "engine" || err != nil {
				t.Fatalf("identity unavailable: %s %v", id, err)
			}
			err := d.resourceReady(context.Background())
			if (err == nil) != (missing == "") {
				t.Fatalf("missing %s: %v", missing, err)
			}
		})
	}
}

func TestResourceUpdateVerifiesLimitsAndRetainsUnconfirmedResponse(t *testing.T) {
	for _, mode := range []string{"success", "lost-response", "warning", "not-applied", "foreign", "stop-before-failure"} {
		t.Run(mode, func(t *testing.T) {
			w := workloadFixture()
			w.Resources = &Resources{CPUMillis: 1000, MemoryMiB: 256}
			running, applied, updates := true, false, 0
			if mode == "stop-before-failure" {
				w.DesiredState = "stopped"
			}
			server := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
				path := strings.TrimPrefix(r.URL.Path, dockerAPI)
				switch {
				case path == "/info":
					fmt.Fprintln(out, `{"MemoryLimit":true,"SwapLimit":true,"CPUCfsQuota":true,"PidsLimit":true}`)
				case path == "/containers/json":
					fmt.Fprintln(out, `[]`)
				case strings.HasSuffix(path, "/json"):
					resources := Resources{CPUMillis: w.Spec.CPUMillis, MemoryMiB: w.Spec.MemoryMiB}
					if applied {
						resources = *w.Resources
					}
					labels := labelsFor(w)
					if mode == "foreign" {
						labels[ownerLabel] = "other"
					}
					json.NewEncoder(out).Encode(map[string]any{"Id": "container", "Config": map[string]any{"Labels": labels},
						"State": map[string]bool{"Running": running}, "HostConfig": map[string]int64{
							"Memory": resources.MemoryMiB * 1024 * 1024, "MemorySwap": resources.MemoryMiB * 1024 * 1024, "NanoCpus": resources.CPUMillis * 1000000},
						"NetworkSettings": map[string]any{"Ports": map[string]any{"25565/udp": []map[string]string{{"HostIp": "0.0.0.0", "HostPort": "25000"}}}}})
				case strings.HasSuffix(path, "/stop"):
					running = false
					out.WriteHeader(204)
				case strings.HasSuffix(path, "/update"):
					updates++
					var body map[string]int64
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body["Memory"] != 256*1024*1024 || body["NanoCpus"] != 1000000000 {
						t.Error("incorrect upgrade body")
					}
					applied = mode != "not-applied" && mode != "stop-before-failure"
					if mode == "lost-response" || mode == "stop-before-failure" {
						http.Error(out, "response lost", 500)
						return
					}
					if mode == "warning" {
						fmt.Fprintln(out, `{"Warnings":["limit ignored"]}`)
					} else {
						fmt.Fprintln(out, `{}`)
					}
				default:
					t.Errorf("unexpected request: %s %s", r.Method, path)
					http.Error(out, "unexpected", 500)
				}
			}))
			defer server.Close()
			d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
			state, err := d.Apply(context.Background(), w)
			if mode == "success" {
				if err != nil || state != "running" {
					t.Fatalf("upgrade failed: %s %v", state, err)
				}
			} else if err == nil {
				t.Fatal("unconfirmed upgrade must fail")
			}
			if mode == "lost-response" {
				state, err = d.Apply(context.Background(), w)
				if err == nil || state != "" || updates != 1 {
					t.Fatalf("unconfirmed response must block delivery and repeat updates: %s %v updates=%d", state, err, updates)
				}
			}
			if mode == "foreign" && updates != 0 {
				t.Fatal("foreign container modified")
			}
			if mode == "stop-before-failure" && running {
				t.Fatal("resource failure prevented shutdown")
			}
		})
	}
}
