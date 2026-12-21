package agent

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAttachConsoleDemultiplexesDockerFrames(t *testing.T) {
	w := workloadFixture()
	input := "say hi\n"
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		path := strings.TrimPrefix(req.URL.Path, dockerAPI)
		if req.Method == "GET" && path == "/containers/dm-"+w.ID+"/json" {
			json.NewEncoder(rw).Encode(map[string]any{
				"Id":     "container-id",
				"Config": map[string]any{"Labels": labelsFor(w)},
				"State":  map[string]bool{"Running": true},
			})
			return
		}
		if req.Method != "POST" || path != "/containers/container-id/attach" {
			http.Error(rw, "unexpected", http.StatusNotFound)
			return
		}
		conn, rwBuf, err := rw.(http.Hijacker).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer conn.Close()
		if _, err = rwBuf.WriteString("HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n"); err != nil {
			return
		}
		if err = rwBuf.Flush(); err != nil {
			return
		}
		gotInput := make([]byte, len(input))
		if _, err = io.ReadFull(conn, gotInput); err != nil {
			t.Errorf("read input: %v", err)
			return
		}
		if string(gotInput) != input {
			t.Errorf("input = %q, want %q", gotInput, input)
		}
		writeConsoleFrame(t, conn, 1, []byte("out\n"))
		writeConsoleFrame(t, conn, 2, []byte("err\n"))
	}))
	defer server.Close()

	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	var output bytes.Buffer
	if err := d.AttachConsole(context.Background(), w, strings.NewReader(input), &output); err != nil {
		t.Fatal(err)
	}
	if got, want := output.String(), "out\nerr\n"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}

func TestConsoleLogsUsesDockerUnixCursor(t *testing.T) {
	w := workloadFixture()
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/json") {
			json.NewEncoder(rw).Encode(map[string]any{"Id": "id", "Config": map[string]any{"Labels": labelsFor(w)}})
			return
		}
		if got := req.URL.Query().Get("since"); got != "1797832035.000000008" {
			t.Errorf("expected Unix seconds with nanoseconds, got %q", got)
		}
		writeConsoleFrame(t, rw, 1, []byte("reply\n"))
	}))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL}
	var output bytes.Buffer
	if err := d.ConsoleLogs(context.Background(), w, "2026-12-21T06:47:15.000000008+01:00", &output); err != nil {
		t.Fatal(err)
	}
	if output.String() != "reply\n" {
		t.Fatalf("output = %q", output.String())
	}
	if err := d.ConsoleLogs(context.Background(), w, "bad-cursor", io.Discard); err == nil {
		t.Fatal("expected invalid cursor rejection")
	}
}

func TestSendConsoleCommandDoesNotWaitForProcessExit(t *testing.T) {
	w := workloadFixture()
	input := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/json") {
			json.NewEncoder(rw).Encode(map[string]any{"Id": "id", "Config": map[string]any{"Labels": labelsFor(w)}, "State": map[string]bool{"Running": true}})
			return
		}
		conn, buf, err := rw.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		fmt.Fprint(buf, "HTTP/1.1 101 UPGRADED\r\n\r\n")
		buf.Flush()
		data, err := io.ReadAll(conn)
		if err != nil {
			t.Error(err)
			return
		}
		input <- string(data)
	}))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := d.SendConsoleCommand(ctx, w, []byte("say hello")); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-input:
		if got != "say hello\n" {
			t.Fatalf("input %q", got)
		}
	case <-ctx.Done():
		t.Fatal("send did not close attach")
	}
}

func TestAttachConsoleRejectsOversizedInputBeforeAttach(t *testing.T) {
	w := workloadFixture()
	var attachCalls int
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		path := strings.TrimPrefix(req.URL.Path, dockerAPI)
		if req.Method == "GET" && path == "/containers/dm-"+w.ID+"/json" {
			json.NewEncoder(rw).Encode(map[string]any{"Id": "container-id", "Config": map[string]any{"Labels": labelsFor(w)}, "State": map[string]bool{"Running": true}})
			return
		}
		attachCalls++
		http.Error(rw, "unexpected", http.StatusInternalServerError)
	}))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	if err := d.AttachConsole(context.Background(), w, strings.NewReader(strings.Repeat("x", maxConsoleInput+1)), io.Discard); err == nil {
		t.Fatal("expected input limit error")
	}
	if attachCalls != 0 {
		t.Fatalf("attach calls = %d, want 0", attachCalls)
	}
}

func TestAttachConsoleRejectsOversizedOutput(t *testing.T) {
	w := workloadFixture()
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		path := strings.TrimPrefix(req.URL.Path, dockerAPI)
		if req.Method == "GET" && path == "/containers/dm-"+w.ID+"/json" {
			json.NewEncoder(rw).Encode(map[string]any{"Id": "container-id", "Config": map[string]any{"Labels": labelsFor(w)}, "State": map[string]bool{"Running": true}})
			return
		}
		conn, rwBuf, err := rw.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		fmt.Fprint(rwBuf, "HTTP/1.1 101 UPGRADED\r\n\r\n")
		_ = rwBuf.Flush()
		frame := make([]byte, 8)
		frame[0] = 1
		binary.BigEndian.PutUint32(frame[4:], maxConsoleOutput+1)
		_, _ = conn.Write(frame)
	}))
	defer server.Close()
	d := &Docker{client: server.Client(), base: server.URL, stateDir: t.TempDir()}
	if err := d.AttachConsole(context.Background(), w, nil, io.Discard); err == nil {
		t.Fatal("expected output limit error")
	}
}

func writeConsoleFrame(t *testing.T, conn io.Writer, stream byte, payload []byte) {
	t.Helper()
	header := make([]byte, 8)
	header[0] = stream
	binary.BigEndian.PutUint32(header[4:], uint32(len(payload)))
	if _, err := conn.Write(append(header, payload...)); err != nil {
		t.Errorf("write frame: %v", err)
	}
}
