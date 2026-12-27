package agent

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReadCrashRejectsInconsistentState(t *testing.T) {
	d := &Docker{stateDir: t.TempDir()}
	valid := crashRecord{
		Revision: 1, ContainerID: "container-one", WindowStarted: time.Now().UTC(),
		RestartCount: 5, Restarts: crashRestartLimit, Protected: true,
	}
	for _, test := range []struct {
		name   string
		change func(*crashRecord)
	}{
		{name: "excessive restarts", change: func(r *crashRecord) { r.Restarts = crashRestartLimit + 1 }},
		{name: "unprotected at limit", change: func(r *crashRecord) { r.Restarts = crashRestartLimit; r.Protected = false }},
		{name: "protected below limit", change: func(r *crashRecord) { r.Restarts--; r.Protected = true }},
	} {
		t.Run(test.name, func(t *testing.T) {
			record := valid
			test.change(&record)
			data, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(filepath.Join(d.stateDir, "workload.crash"), data, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err = d.readCrash("workload"); err == nil {
				t.Fatal("accepted inconsistent crash-protection record")
			}
		})
	}
}

func TestObserveCrashWindow(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	w := workloadFixture()
	c := inspection{ID: "container-one", State: struct {
		Running    bool
		Paused     bool
		Restarting bool
		ExitCode   int
		OOMKilled  bool
		StartedAt  string
	}{StartedAt: now.Format(time.RFC3339Nano)}}
	baseline, protected, err := observeCrash(nil, w, c, now)
	if err != nil || protected || baseline.Restarts != 0 {
		t.Fatalf("expected a new container baseline, got %+v protected=%t err=%v", baseline, protected, err)
	}

	for restart := 1; restart < crashRestartLimit; restart++ {
		c.RestartCount = restart
		var next crashRecord
		next, protected, err = observeCrash(&baseline, w, c, now.Add(time.Duration(restart)*time.Second))
		if err != nil || protected || next.Restarts != restart {
			t.Fatalf("restart %d: expected unprotected count %d, got %+v protected=%t err=%v", restart, restart, next, protected, err)
		}
		baseline = next
	}

	c.RestartCount = crashRestartLimit
	last, protected, err := observeCrash(&baseline, w, c, now.Add(crashRestartLimit*time.Second))
	if err != nil || !protected || !last.Protected {
		t.Fatalf("expected protection at restart %d, got %+v protected=%t err=%v", crashRestartLimit, last, protected, err)
	}

	// 保护状态绑定修订，容器变化不得绕过；新修订才建立新基线。
	c.ID = "container-two"
	kept, protected, err := observeCrash(&last, w, c, now.Add(crashRestartLimit*time.Second))
	if err != nil || !protected || !kept.Protected || kept.ContainerID != last.ContainerID {
		t.Fatalf("replacement container bypassed protection: %+v protected=%t err=%v", kept, protected, err)
	}
	w.Revision++
	reset, protected, err := observeCrash(&last, w, c, now.Add(crashRestartLimit*time.Second))
	if err != nil || protected || reset.Revision != w.Revision || reset.Restarts != 0 {
		t.Fatalf("new revision inherited crash history: %+v protected=%t err=%v", reset, protected, err)
	}
}

func TestObserveCrashWindowExpiresAndStableRuntimeResets(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	w := workloadFixture()
	c := inspection{ID: "container-one", RestartCount: 4, State: struct {
		Running    bool
		Paused     bool
		Restarting bool
		ExitCode   int
		OOMKilled  bool
		StartedAt  string
	}{}}
	previous := crashRecord{Revision: w.Revision, ContainerID: c.ID, RestartCount: 4, WindowStarted: now, Restarts: 4}
	c.RestartCount = 5
	if next, protected, err := observeCrash(&previous, w, c, now.Add(crashWindow)); err != nil || protected || next.Restarts != 1 {
		t.Fatalf("expired window should reset count, got %+v protected=%t err=%v", next, protected, err)
	}

	previous.RestartCount = 5
	previous.Restarts = 4
	started := now.Add(2 * time.Second)
	previous.StartedAt = now.Format(time.RFC3339Nano)
	c.RestartCount = 6
	c.State.Running = true
	c.State.StartedAt = started.Format(time.RFC3339Nano)
	next, protected, err := observeCrash(&previous, w, c, now.Add(12*time.Second))
	if err != nil || protected || next.Restarts != 0 {
		t.Fatalf("stable process should clear transient restart count, got %+v protected=%t err=%v", next, protected, err)
	}

	// 被暂停的容器不满足稳定运行条件。
	previous.Restarts = 4
	previous.StartedAt = now.Add(-time.Second).Format(time.RFC3339Nano)
	c.State.Paused = true
	c.State.StartedAt = now.Format(time.RFC3339Nano)
	next, protected, err = observeCrash(&previous, w, c, now.Add(11*time.Second))
	if err != nil || !protected || next.Restarts != crashRestartLimit {
		t.Fatalf("paused process must not reset crash count, got %+v protected=%t err=%v", next, protected, err)
	}
}

func TestCrashWindowStartsAtFirstRestartAndIdleChecksDoNotWrite(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	w := workloadFixture()
	c := inspection{ID: "container-one", RestartCount: 12}
	c.State.Running = true
	c.State.StartedAt = now.Add(-time.Hour).Format(time.RFC3339Nano)
	baseline, _, err := observeCrash(nil, w, c, now)
	if err != nil {
		t.Fatal(err)
	}
	for _, after := range []time.Duration{time.Minute, 2 * crashWindow} {
		got, protected, err := observeCrash(&baseline, w, c, now.Add(after))
		if err != nil || protected || got != baseline {
			t.Errorf("unchanged healthy container would rewrite its record after %s: %+v, %v", after, got, err)
		}
	}

	// 首次重启恰逢基线即将过期，随后几秒内的重启仍属于同一轮。
	c.State.Restarting = true
	c.RestartCount += crashRestartLimit - 1
	first, protected, err := observeCrash(&baseline, w, c, now.Add(crashWindow-time.Second))
	if err != nil || protected || first.Restarts != crashRestartLimit-1 {
		t.Fatalf("unexpected first restart batch: %+v, %v", first, err)
	}
	c.RestartCount++
	last, protected, err := observeCrash(&first, w, c, now.Add(crashWindow))
	if err != nil || !protected || !last.Protected {
		t.Fatalf("baseline age split a single restart burst: %+v, %v", last, err)
	}
}
