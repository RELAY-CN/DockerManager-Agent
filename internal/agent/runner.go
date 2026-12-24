package agent

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Runner 持节点凭证出站连接控制面，心跳与容器执行独立运行。
type Runner struct {
	url, nodeID, engineID string
	signingKey            ed25519.PrivateKey
	epoch                 atomic.Pointer[string]
	http                  *http.Client
	docker                *Docker
	tasks                 map[string]*execution
	taskCursor            map[bool]string
	controlMu             sync.Mutex
	controlLocks          map[string]chan struct{}
	metrics               metricSampler
	backupsEnabled        atomic.Bool
}

type execution struct {
	revision uint64
	urgent   bool
	cancel   context.CancelFunc
	done     chan struct{}
	retryAt  time.Time
}

// 只记录正在执行的实例。慢拉取不占用其他实例的锁，等待者可随命令过期或修订变化退出。
func (r *Runner) lockControl(ctx context.Context, id string) (func(), error) {
	for {
		r.controlMu.Lock()
		if err := ctx.Err(); err != nil {
			r.controlMu.Unlock()
			return nil, err
		}
		if done := r.controlLocks[id]; done != nil {
			r.controlMu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-done:
				continue
			}
		}
		if r.controlLocks == nil {
			r.controlLocks = make(map[string]chan struct{})
		}
		done := make(chan struct{})
		r.controlLocks[id] = done
		r.controlMu.Unlock()
		return func() {
			r.controlMu.Lock()
			delete(r.controlLocks, id)
			close(done)
			r.controlMu.Unlock()
		}, nil
	}
}

type controlCommand struct {
	ID         string    `json:"id"`
	Kind       string    `json:"kind"`
	WorkloadID string    `json:"workloadId"`
	NodeID     string    `json:"nodeId"`
	Revision   uint64    `json:"revision"`
	ExpiresAt  time.Time `json:"expiresAt"`
	Payload    []byte    `json:"payload"`
}

// NewRunner 验证可信主控地址，禁用重定向以免向其他站点发送节点凭证。
func NewRunner(address, token string, docker *Docker) (*Runner, error) {
	u, err := url.Parse(address)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(address, "?#") || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("manager URL must be an absolute origin")
	}
	if u.Scheme != "https" {
		return nil, errors.New("manager URL requires HTTPS")
	}
	version, rest, _ := strings.Cut(token, "_")
	id, secret, _ := strings.Cut(rest, "_")
	seed, err := hex.DecodeString(secret)
	if version != "dm2" || !idPattern.MatchString(id) || err != nil || len(seed) != ed25519.SeedSize || secret != strings.ToLower(secret) {
		return nil, errors.New("DM_NODE_TOKEN requires a dm2 credential; rotate it on the existing manager node")
	}
	return &Runner{url: u.Scheme + "://" + u.Host, nodeID: id, signingKey: ed25519.NewKeyFromSeed(seed), docker: docker,
		http: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("manager redirects are not allowed") }}}, nil
}

func (r *Runner) request(ctx context.Context, method, path string, body, out any) error {
	var data []byte
	if body != nil {
		var e error
		data, e = json.Marshal(body)
		if e != nil {
			return e
		}
	}
	req, e := http.NewRequestWithContext(ctx, method, r.url+"/api/v1/agent"+path, bytes.NewReader(data))
	if e != nil {
		return e
	}
	req.Header.Set("Content-Type", "application/json")
	if (path == "/register" || path == "/heartbeat") && runtime.GOOS == "linux" && (runtime.GOARCH == "amd64" || runtime.GOARCH == "arm64") {
		req.Header.Set("X-DM-Backups", "1")
		if r.docker != nil && r.docker.diskMiB > 0 {
			var info struct{ DockerRootDir string }
			check, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := r.docker.json(check, "GET", "/info", nil, &info)
			cancel()
			if err == nil && filepath.IsAbs(info.DockerRootDir) {
				err = quotaReady(filepath.Join(info.DockerRootDir, "volumes"), r.docker.diskMiB)
				if err == nil {
					req.Header.Set("X-DM-Disk-MiB", strconv.FormatInt(r.docker.diskMiB, 10))
				}
			}
			if err != nil {
				slog.Warn("disk scheduling disabled", "error", err)
			}
		}
	}
	client := r.http
	if (strings.HasPrefix(path, "/migrations/") || strings.HasPrefix(path, "/backups/")) && strings.HasSuffix(path, "/complete") {
		copy := *r.http
		copy.Timeout = 5 * time.Minute
		client = &copy
	}
	res, e := r.doSigned(client, req, data)
	if e != nil {
		return e
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return &managerError{status: res.StatusCode}
	}
	if out == nil {
		_, e = io.Copy(io.Discard, io.LimitReader(res.Body, 4<<20))
		return e
	}
	return json.NewDecoder(io.LimitReader(res.Body, 16<<20)).Decode(out)
}

func (r *Runner) heartbeat(ctx context.Context, path string) error {
	body := map[string]any{}
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	id, identityErr := r.docker.EngineID(check)
	cancel()
	if path == "/register" {
		if identityErr != nil {
			return identityErr
		}
		body["engineId"] = id
	} else if identityErr == nil && id != r.engineID {
		identityErr = errors.New("Docker Engine identity changed; refusing workload mutations")
	}
	check, cancel = context.WithTimeout(ctx, 5*time.Second)
	ready := identityErr == nil && r.docker.Ready(check) && r.docker.resourceReady(check) == nil
	cancel()
	var node struct {
		ID               string `json:"id"`
		MetricsSupported bool   `json:"metricsSupported"`
		BackupSupported  bool   `json:"backupSupported"`
	}
	body["ready"] = ready
	body["resourceReports"] = true
	body["migrationSupported"] = true
	body["powerActions"] = true
	samples := r.metrics.take()
	if ready && path == "/heartbeat" && len(samples) > 0 {
		body["metrics"] = samples
	}
	err := r.request(ctx, "POST", path, body, &node)
	if isManagerStatus(err, http.StatusBadRequest) && body["metrics"] != nil {
		// 主控回滚时旧版会拒绝未知字段，仅重试不含统计的幂等心跳。
		slog.Warn("manager rejected metrics, renegotiating heartbeat")
		delete(body, "metrics")
		err = r.request(ctx, "POST", path, body, &node)
	}
	if err != nil {
		return err
	}
	if r.nodeID != node.ID {
		return errors.New("manager changed node identity")
	}
	if path == "/register" {
		r.engineID = id
	}
	r.metrics.supported.Store(ready && node.MetricsSupported)
	r.backupsEnabled.Store(ready && node.BackupSupported)
	return identityErr
}

func (r *Runner) checkEngine(ctx context.Context) error {
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	id, err := r.docker.EngineID(check)
	if err != nil {
		return err
	}
	// 同一 socket 换成空数据目录时禁止重建服务器，避免把数据丢失伪装成正常运行。
	if r.engineID == "" || id != r.engineID {
		return errors.New("Docker Engine identity changed; refusing workload mutations")
	}
	return nil
}

func wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Run 注册后持续收敛，ctx 取消时等待心跳退出，不停止现有游戏容器。
func (r *Runner) Run(ctx context.Context) error {
	for {
		check, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := r.docker.negotiate(check)
		cancel()
		if err == nil {
			err = r.heartbeat(ctx, "/register")
		}
		if err == nil {
			break
		} else {
			slog.Warn("node registration failed", "error", err)
		}
		if !wait(ctx, 5*time.Second) {
			return ctx.Err()
		}
	}
	slog.Info("node registered", "nodeId", r.nodeID)
	r.metrics.jobs = make(chan []Workload)
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		r.sampleMetrics(ctx)
	}()
	workers.Add(1)
	go func() {
		defer workers.Done()
		for wait(ctx, 10*time.Second) {
			if err := r.heartbeat(ctx, "/heartbeat"); err != nil {
				slog.Warn("heartbeat failed", "error", err)
			}
		}
	}()
	workers.Add(1)
	go func() {
		defer workers.Done()
		for ctx.Err() == nil {
			err := r.processCommand(ctx)
			if err == nil {
				continue
			}
			if !isManagerStatus(err, 404) && ctx.Err() == nil {
				slog.Warn("control command failed", "error", err)
			}
			if !wait(ctx, 250*time.Millisecond) {
				return
			}
		}
	}()
	defer workers.Wait()
	workers.Add(1)
	go func() { defer workers.Done(); r.migrations(ctx) }()
	workers.Add(1)
	go func() { defer workers.Done(); r.backups(ctx) }()
	defer r.http.CloseIdleConnections()
	defer r.stopExecutions()
	for {
		if err := r.reconcile(ctx); err != nil {
			slog.Warn("reconcile failed", "error", err)
		}
		if !wait(ctx, 5*time.Second) {
			return ctx.Err()
		}
	}
}

func isManagerStatus(err error, status int) bool {
	var e *managerError
	return errors.As(err, &e) && e.status == status
}

func (r *Runner) processCommand(ctx context.Context) error {
	var command controlCommand
	if err := r.request(ctx, "GET", "/commands/next", nil, &command); err != nil {
		return err
	}
	if !idPattern.MatchString(command.ID) || command.NodeID != r.nodeID {
		return errors.New("invalid or expired control command")
	}
	output, commandErr := r.executeCommand(ctx, command)
	body := map[string]any{"success": commandErr == nil, "error": errorText(commandErr), "result": output}
	// 只重试回执，不能重放可能已改变游戏状态的输入。
	var receiptErr error
	for attempt := 0; attempt < 3; attempt++ {
		receiptErr = r.request(ctx, "POST", "/commands/"+command.ID+"/complete", body, nil)
		if receiptErr == nil || isManagerStatus(receiptErr, 409) || !wait(ctx, 250*time.Millisecond) {
			return receiptErr
		}
	}
	return receiptErr
}

func (r *Runner) executeCommand(ctx context.Context, command controlCommand) ([]byte, error) {
	if !idPattern.MatchString(command.WorkloadID) || command.Revision == 0 || !command.ExpiresAt.After(time.Now()) {
		return nil, errors.New("invalid or expired control command")
	}
	operationCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	operationCtx, deadlineCancel := context.WithDeadline(operationCtx, command.ExpiresAt)
	defer deadlineCancel()
	unlock, err := r.lockControl(operationCtx, command.WorkloadID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := r.checkEngine(operationCtx); err != nil {
		return nil, err
	}
	var workload Workload
	if err := r.request(operationCtx, "GET", "/workloads/"+command.WorkloadID, nil, &workload); err != nil {
		return nil, err
	}
	if workload.ID != command.WorkloadID || workload.NodeID != command.NodeID || workload.Revision != command.Revision || workload.DesiredState == "deleted" {
		return nil, errors.New("control command revision does not match workload")
	}
	var output bytes.Buffer
	var commandErr error
	switch command.Kind {
	case "console":
		commandErr = r.docker.SendConsoleCommand(operationCtx, workload, command.Payload)
	case "logs":
		commandErr = r.docker.ConsoleLogs(operationCtx, workload, string(command.Payload), &output)
	case "file":
		return r.docker.Files(operationCtx, workload, command.Payload)
	default:
		commandErr = errors.New("unsupported control command")
	}
	return output.Bytes(), commandErr
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	if len(message) > 1900 {
		return message[:1900]
	}
	return message
}

func (r *Runner) reconcile(ctx context.Context) error {
	if err := r.checkEngine(ctx); err != nil {
		for _, task := range r.tasks {
			task.cancel()
		}
		return err
	}
	if r.tasks == nil {
		r.tasks = map[string]*execution{}
		r.taskCursor = map[bool]string{}
	}
	latest := map[string]Workload{}
	ordered := []Workload{}
	after := ""
	for {
		var page struct {
			Items []Workload `json:"items"`
			Next  string     `json:"next"`
		}
		if err := r.request(ctx, "GET", "/workloads?after="+url.QueryEscape(after), nil, &page); err != nil {
			return err
		}
		for _, w := range page.Items {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if w.NodeID != r.nodeID {
				return errors.New("manager assigned another node's workload")
			}
			latest[w.ID] = w
			ordered = append(ordered, w)
		}
		if page.Next == "" {
			break
		}
		if page.Next <= after {
			return errors.New("manager returned a non-advancing cursor")
		}
		after = page.Next
	}
	// 采样只读本轮完整快照，不能占用电源执行槽位或等待慢 Engine。
	if r.metrics.supported.Load() {
		select {
		case r.metrics.jobs <- ordered:
		default:
		}
	}
	active := map[bool]int{}
	for id, task := range r.tasks {
		w, exists := latest[id]
		if !exists || w.Revision != task.revision {
			task.cancel()
		}
		select {
		case <-task.done:
			if !exists {
				delete(r.tasks, id)
			}
		default:
			active[task.urgent]++
		}
	}
	for _, urgent := range []bool{true, false} {
		r.dispatch(ctx, ordered, urgent, active[urgent])
	}
	return nil
}

// 主控按 ID 升序分页。启动与停删独立轮转，避免靠前的重试任务反复占满各自的四个槽位。
func (r *Runner) dispatch(ctx context.Context, ordered []Workload, urgent bool, active int) {
	start := sort.Search(len(ordered), func(i int) bool { return ordered[i].ID > r.taskCursor[urgent] })
	for i := 0; i < len(ordered) && active < 4; i++ {
		w := ordered[(start+i)%len(ordered)]
		if isUrgent := w.DesiredState != "running"; isUrgent != urgent {
			continue
		}
		if task := r.tasks[w.ID]; task != nil {
			select {
			case <-task.done:
				if task.revision == w.Revision && time.Now().Before(task.retryAt) {
					continue
				}
			default:
				continue // 同一实例在取消完成前不得并行变更。
			}
		}
		operation, cancel := context.WithTimeout(ctx, 5*time.Minute)
		task := &execution{revision: w.Revision, urgent: urgent, cancel: cancel, done: make(chan struct{})}
		r.tasks[w.ID] = task
		r.taskCursor[urgent] = w.ID
		active++
		go func() {
			defer close(task.done)
			defer cancel()
			delay := time.Minute
			if err := r.execute(operation, w); err != nil {
				delay = 15 * time.Second
				if operation.Err() == nil {
					slog.Warn("workload reconciliation failed", "workloadId", w.ID, "error", err)
				}
			}
			task.retryAt = time.Now().Add(delay)
		}()
	}
}

func (r *Runner) stopExecutions() {
	for _, task := range r.tasks {
		task.cancel()
	}
	for _, task := range r.tasks {
		<-task.done
	}
}

func (r *Runner) execute(ctx context.Context, w Workload) error {
	// 与迁移和文件操作共享锁，不能把仍在执行的变更误判为重启遗留。
	unlock, err := r.lockControl(ctx, w.ID)
	if err != nil {
		return err
	}
	defer unlock()
	current := func() error {
		var latest Workload
		if err := r.request(ctx, "GET", "/workloads/"+w.ID, nil, &latest); err != nil {
			return err
		}
		if latest.NodeID != w.NodeID || latest.Revision != w.Revision || latest.DesiredState != w.DesiredState {
			return errors.New("workload intent changed")
		}
		return r.checkEngine(ctx)
	}
	if err := current(); err != nil {
		return err
	}
	state, err := r.docker.apply(ctx, w, current)
	report := Report{Revision: w.Revision, State: state}
	if err == nil && state != "deleted" {
		requestedAt := time.Now()
		container, inspectErr := r.docker.inspect(ctx, w)
		if inspectErr == nil {
			report.Resources, err = r.docker.reportResources(ctx, w, container, requestedAt)
			if err == nil && state == "running" && w.Spec.DiskMiB > 0 {
				if err = r.docker.guardQuota(ctx, w, container, current); err == nil {
					report.DiskMiB = w.Spec.DiskMiB
				}
			}
		} else if state == "stopped" && isStatus(inspectErr, 404) {
			// 迁移归档后会移除已确认停止的源容器。未确认的升配仍需实际额度证据。
			if w.ObservedRevision == w.Revision && w.ObservedState == "stopped" {
				return nil
			}
			if w.Resources != nil {
				err = errors.New("missing stopped container cannot confirm resource limits")
			}
		} else {
			err = inspectErr
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if identityErr := r.checkEngine(ctx); identityErr != nil {
		return identityErr
	}
	if err != nil {
		report.State = "error"
		report.Error = err.Error()
		if len(report.Error) > 1900 {
			report.Error = report.Error[:1900]
		}
	}
	if requestErr := r.request(ctx, "POST", "/workloads/"+w.ID+"/report", report, nil); requestErr != nil {
		return requestErr
	}
	return err
}

type managerError struct{ status int }

func (e *managerError) Error() string { return fmt.Sprintf("manager HTTP %d", e.status) }
