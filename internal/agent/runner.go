package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Runner 持节点凭证出站连接控制面，心跳与容器执行独立运行。
type Runner struct {
	url, token, nodeID, engineID string
	http                         *http.Client
	docker                       *Docker
}

// NewRunner 验证可信主控地址，禁用重定向以免向其他站点发送节点凭证。
func NewRunner(address, token string, docker *Docker) (*Runner, error) {
	u, err := url.Parse(address)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(address, "?#") || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("manager URL must be an absolute origin")
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost" || u.Hostname() == "::1")) {
		return nil, errors.New("manager URL requires HTTPS except on loopback")
	}
	if len(token) < 32 {
		return nil, errors.New("DM_NODE_TOKEN must contain at least 32 characters")
	}
	return &Runner{url: u.Scheme + "://" + u.Host, token: token, docker: docker, http: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("manager redirects are not allowed") }}}, nil
}

func (r *Runner) request(ctx context.Context, method, path string, body, out any) error {
	var input io.Reader
	if body != nil {
		data, e := json.Marshal(body)
		if e != nil {
			return e
		}
		input = bytes.NewReader(data)
	}
	req, e := http.NewRequestWithContext(ctx, method, r.url+"/api/v1/agent"+path, input)
	if e != nil {
		return e
	}
	req.Header.Set("Authorization", "Bearer "+r.token)
	req.Header.Set("Content-Type", "application/json")
	res, e := r.http.Do(req)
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
	ready := identityErr == nil && r.docker.Ready(check)
	cancel()
	var node struct {
		ID string `json:"id"`
	}
	body["ready"] = ready
	if err := r.request(ctx, "POST", path, body, &node); err != nil {
		return err
	}
	if !idPattern.MatchString(node.ID) || (r.nodeID != "" && r.nodeID != node.ID) {
		return errors.New("manager changed node identity")
	}
	if path == "/register" {
		r.nodeID = node.ID
		r.engineID = id
	}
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
		if err := r.heartbeat(ctx, "/register"); err == nil {
			break
		} else {
			slog.Warn("node registration failed", "error", err)
		}
		if !wait(ctx, 5*time.Second) {
			return ctx.Err()
		}
	}
	slog.Info("node registered", "nodeId", r.nodeID)
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		for wait(ctx, 10*time.Second) {
			if err := r.heartbeat(ctx, "/heartbeat"); err != nil {
				slog.Warn("heartbeat failed", "error", err)
			}
		}
	}()
	defer workers.Wait()
	defer r.http.CloseIdleConnections()
	for {
		if err := r.reconcile(ctx); err != nil {
			slog.Warn("reconcile failed", "error", err)
		}
		if !wait(ctx, 5*time.Second) {
			return ctx.Err()
		}
	}
}

func (r *Runner) reconcile(ctx context.Context) error {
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
			if err := r.checkEngine(ctx); err != nil {
				return err
			}
			operation, cancel := context.WithTimeout(ctx, 5*time.Minute)
			state, err := r.docker.Apply(operation, w)
			cancel()
			if identityErr := r.checkEngine(ctx); identityErr != nil {
				return identityErr
			}
			report := Report{Revision: w.Revision, State: state}
			if err != nil {
				report.State = "error"
				report.Error = err.Error()
				if len(report.Error) > 1900 {
					report.Error = report.Error[:1900]
				}
				slog.Warn("workload apply failed", "workloadId", w.ID, "revision", w.Revision, "error", err)
			}
			if err = r.request(ctx, "POST", "/workloads/"+w.ID+"/report", report, nil); err != nil {
				var rejected *managerError
				if errors.As(err, &rejected) && rejected.status == 409 {
					continue
				}
				return err
			}
		}
		if page.Next == "" {
			return nil
		}
		if page.Next <= after {
			return errors.New("manager returned a non-advancing cursor")
		}
		after = page.Next
	}
}

type managerError struct{ status int }

func (e *managerError) Error() string { return fmt.Sprintf("manager HTTP %d", e.status) }
