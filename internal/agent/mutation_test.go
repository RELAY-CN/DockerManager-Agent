package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCancelledCreateWaitsForDockerResponse(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		close(entered)
		<-release
		fmt.Fprintln(out, `{}`)
	}))
	defer s.Close()
	d := &Docker{client: s.Client(), base: s.URL, stateDir: t.TempDir()}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.mutate(ctx, workloadFixture(), "create", "POST", "/containers/create", nil, nil) }()
	<-entered
	cancel()
	select {
	case err := <-done:
		close(release)
		t.Fatalf("cancel released in-flight mutation: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestLostCreateResponseCannotConfirmDeletionAfterAgentRestart(t *testing.T) {
	w := workloadFixture()
	var exists atomic.Bool
	var deletes atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		path := strings.TrimPrefix(req.URL.Path, dockerAPI)
		switch {
		case path == "/containers/create":
			connection, _, _ := out.(http.Hijacker).Hijack()
			connection.Close() // Docker 已接收，但尚未注册容器，响应连接丢失。
		case path == "/containers/json":
			fmt.Fprintln(out, `[]`)
		case req.Method == "DELETE":
			deletes.Add(1)
			exists.Store(false)
			out.WriteHeader(204)
		case exists.Load():
			json.NewEncoder(out).Encode(map[string]any{"Id": "container", "Config": map[string]any{"Labels": labelsFor(w)}, "State": map[string]bool{"Running": false}})
		default:
			http.Error(out, "absent", 404)
		}
	}))
	defer s.Close()
	dir := t.TempDir()
	d := &Docker{client: s.Client(), base: s.URL, stateDir: dir}
	if err := d.mutate(context.Background(), w, "create", "POST", "/containers/create", nil, nil); err == nil {
		t.Fatal("lost response accepted")
	}
	d = &Docker{client: s.Client(), base: s.URL, stateDir: dir}
	w.DesiredState = "deleted"
	if state, err := d.Apply(context.Background(), w); err == nil || state == "deleted" {
		t.Fatal("uncertain create reported deleted")
	}
	if deletes.Load() != 0 {
		t.Fatal("unexpected delete before create became visible")
	}
	exists.Store(true)
	if state, err := d.Apply(context.Background(), w); err != nil || state != "deleted" {
		t.Fatalf("late create not cleaned: %s %v", state, err)
	}
	if deletes.Load() != 1 {
		t.Fatal("late container was not removed")
	}
}

func TestLostUpdateResponseCannotBeConfirmedFromHostConfig(t *testing.T) {
	w := workloadFixture()
	w.Spec.Ports = nil
	w.Resources = &Resources{CPUMillis: 2000, MemoryMiB: 1024}
	s := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		if req.Method == "POST" {
			connection, _, _ := out.(http.Hijacker).Hijack()
			connection.Close()
			return
		}
		// Docker 会先写 HostConfig，再更新运行时；新配置可见不能证明升配完成。
		json.NewEncoder(out).Encode(map[string]any{
			"Id": "container", "Config": map[string]any{"Labels": labelsFor(w)},
			"State":      map[string]bool{"Running": true},
			"HostConfig": map[string]int64{"Memory": 1024 * 1024 * 1024, "MemorySwap": 1024 * 1024 * 1024, "NanoCPUs": 2_000_000_000},
		})
	}))
	defer s.Close()
	dir := t.TempDir()
	d := &Docker{client: s.Client(), base: s.URL, stateDir: dir}
	if err := d.mutate(context.Background(), w, "update", "POST", "/containers/container/update", nil, nil); err == nil {
		t.Fatal("lost response accepted")
	}
	d = &Docker{client: s.Client(), base: s.URL, stateDir: dir}
	if state, err := d.Apply(context.Background(), w); err == nil || state == "running" {
		t.Fatal("unconfirmed runtime update reported as delivered")
	}
	if _, err := os.Stat(d.marker(w.ID)); err != nil {
		t.Fatalf("unconfirmed update marker must survive restart: %v", err)
	}
}
