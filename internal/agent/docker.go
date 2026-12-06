package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const ownerLabel = "io.relay-cn.dockermanager.workload"
const specLabel = "io.relay-cn.dockermanager.spec"
const dockerAPI = "/v1.45"

// Docker 仅允许通过本机 Unix socket 操作 Engine，所有调用接受取消信号。
type Docker struct {
	client *http.Client
	base   string
}

// NewDocker 创建连接 Docker 26+ 的本机客户端，不提供未加密 TCP 入口。
func NewDocker(socket string) (*Docker, error) {
	if !filepath.IsAbs(socket) {
		return nil, errors.New("Docker socket must be an absolute local path")
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "unix", socket)
	}, MaxIdleConnsPerHost: 4, ResponseHeaderTimeout: 60 * time.Second, IdleConnTimeout: 60 * time.Second}
	return &Docker{client: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("Docker redirects are not allowed") }}, base: "http://docker"}, nil
}

// Close 释放连接池；应在执行循环全部退出后调用。
func (d *Docker) Close() { d.client.CloseIdleConnections() }

type dockerError struct {
	status  int
	message string
}

func (e *dockerError) Error() string { return fmt.Sprintf("Docker HTTP %d: %s", e.status, e.message) }
func isStatus(err error, status int) bool {
	var e *dockerError
	return errors.As(err, &e) && e.status == status
}

func (d *Docker) request(ctx context.Context, method, path string, body any) (*http.Response, error) {
	var input io.Reader
	if body != nil {
		encoded, e := json.Marshal(body)
		if e != nil {
			return nil, e
		}
		input = bytes.NewReader(encoded)
	}
	req, e := http.NewRequestWithContext(ctx, method, d.base+dockerAPI+path, input)
	if e != nil {
		return nil, e
	}
	req.Header.Set("Content-Type", "application/json")
	res, e := d.client.Do(req)
	if e != nil {
		return nil, e
	}
	if res.StatusCode >= 200 && res.StatusCode < 300 || res.StatusCode == 304 {
		return res, nil
	}
	defer res.Body.Close()
	message, e := io.ReadAll(io.LimitReader(res.Body, 1024))
	if e != nil {
		return nil, e
	}
	return nil, &dockerError{res.StatusCode, strings.TrimSpace(string(message))}
}

func (d *Docker) json(ctx context.Context, method, path string, body, out any) error {
	r, e := d.request(ctx, method, path, body)
	if e != nil {
		return e
	}
	defer r.Body.Close()
	if out == nil {
		_, e = io.Copy(io.Discard, io.LimitReader(r.Body, 1<<20))
		return e
	}
	return json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(out)
}

// Ready 实际调用 Docker ping，失败不伪装成在线。
func (d *Docker) Ready(ctx context.Context) bool {
	r, e := d.request(ctx, "GET", "/_ping", nil)
	if e != nil {
		return false
	}
	defer r.Body.Close()
	b, e := io.ReadAll(io.LimitReader(r.Body, 16))
	return e == nil && strings.TrimSpace(string(b)) == "OK"
}

// EngineID 读取 Docker 持久主机标识，用于防止同一物理容量被重复登记。
func (d *Docker) EngineID(ctx context.Context) (string, error) {
	var info struct {
		ID string `json:"ID"`
	}
	if err := d.json(ctx, "GET", "/info", nil, &info); err != nil {
		return "", err
	}
	if info.ID == "" {
		return "", errors.New("Docker did not return an Engine ID")
	}
	return info.ID, nil
}

type inspection struct {
	ID              string                             `json:"Id"`
	Config          struct{ Labels map[string]string } `json:"Config"`
	State           struct{ Running bool }             `json:"State"`
	NetworkSettings struct {
		Ports map[string][]struct {
			HostIP   string `json:"HostIp"`
			HostPort string
		}
	} `json:"NetworkSettings"`
}

func labelsFor(w Workload) map[string]string {
	b, _ := json.Marshal(w.Spec)
	hash := sha256.Sum256(b)
	return map[string]string{ownerLabel: w.ID, specLabel: hex.EncodeToString(hash[:])}
}
func (d *Docker) inspect(ctx context.Context, w Workload) (inspection, error) {
	var result inspection
	err := d.json(ctx, "GET", "/containers/dm-"+w.ID+"/json", nil, &result)
	foreign := err == nil && result.Config.Labels[ownerLabel] != w.ID
	if isStatus(err, 404) || foreign {
		// 名称可被运维修改；查归属标签防止漏删或双挂同一数据卷。
		filters, _ := json.Marshal(map[string][]string{"label": {ownerLabel + "=" + w.ID}})
		var matches []struct {
			ID string `json:"Id"`
		}
		if e := d.json(ctx, "GET", "/containers/json?all=true&filters="+url.QueryEscape(string(filters)), nil, &matches); e != nil {
			return result, e
		}
		if len(matches) > 1 {
			return result, errors.New("multiple containers claim this workload; manual reconciliation required")
		}
		if len(matches) == 1 {
			err = d.json(ctx, "GET", "/containers/"+url.PathEscape(matches[0].ID)+"/json", nil, &result)
		} else if foreign && w.DesiredState == "deleted" {
			// 外部容器占用原名不影响清理结果；归属标签查询已证实受管容器不存在。
			return inspection{}, &dockerError{status: 404, message: "managed container absent"}
		}
	}
	if err != nil {
		return result, err
	}
	if result.ID == "" || result.Config.Labels[ownerLabel] != w.ID || (w.DesiredState != "deleted" && result.Config.Labels[specLabel] != labelsFor(w)[specLabel]) {
		return result, errors.New("container name is occupied by an unmanaged or incompatible container")
	}
	return result, nil
}

func (d *Docker) volume(ctx context.Context, w Workload) error {
	name := "dm-" + w.ID
	var volume struct{ Labels map[string]string }
	err := d.json(ctx, "GET", "/volumes/"+name, nil, &volume)
	if isStatus(err, 404) {
		if err = d.json(ctx, "POST", "/volumes/create", map[string]any{"Name": name, "Labels": map[string]string{ownerLabel: w.ID}}, nil); err != nil {
			return err
		}
		err = d.json(ctx, "GET", "/volumes/"+name, nil, &volume)
	}
	if err != nil {
		return err
	}
	if volume.Labels[ownerLabel] != w.ID {
		return errors.New("data volume is not owned by this workload")
	}
	return nil
}

func (d *Docker) pull(ctx context.Context, image string) error {
	r, err := d.request(ctx, "POST", "/images/create?fromImage="+url.QueryEscape(image), nil)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	// Docker 的拉取错误可能位于成功 HTTP 响应的 JSON 流内。
	limited := &io.LimitedReader{R: r.Body, N: 32 << 20}
	decoder := json.NewDecoder(limited)
	for {
		var progress struct {
			Error       string                   `json:"error"`
			ErrorDetail struct{ Message string } `json:"errorDetail"`
		}
		err = decoder.Decode(&progress)
		if err == io.EOF && limited.N > 0 {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read image pull: %w", err)
		}
		if progress.Error != "" || progress.ErrorDetail.Message != "" {
			return fmt.Errorf("image pull failed: %s %s", progress.Error, progress.ErrorDetail.Message)
		}
	}
}

func (d *Docker) create(ctx context.Context, w Workload) error {
	if err := d.volume(ctx, w); err != nil {
		return err
	}
	if err := d.pull(ctx, w.Spec.Image); err != nil {
		return err
	}
	env := []string{}
	for k, v := range w.Spec.Env {
		env = append(env, k+"="+v)
	}
	sort.Strings(env)
	exposed := map[string]any{}
	bindings := map[string]any{}
	for _, p := range w.Spec.Ports {
		key := fmt.Sprintf("%d/%s", p.ContainerPort, p.Protocol)
		exposed[key] = struct{}{}
		bindings[key] = []map[string]string{{"HostIp": "0.0.0.0", "HostPort": strconv.Itoa(p.HostPort)}}
	}
	config := map[string]any{
		"Image": w.Spec.Image, "Cmd": w.Spec.Command, "Env": env, "Labels": labelsFor(w), "ExposedPorts": exposed, "OpenStdin": true, "Tty": false,
		"HostConfig": map[string]any{
			"Memory": w.Spec.MemoryMiB * 1024 * 1024, "MemorySwap": w.Spec.MemoryMiB * 1024 * 1024, "NanoCpus": w.Spec.CPUMillis * 1_000_000, "PidsLimit": 512,
			"CapDrop": []string{"ALL"}, "SecurityOpt": []string{"no-new-privileges:true"}, "RestartPolicy": map[string]string{"Name": "unless-stopped"},
			"PortBindings": bindings, "Mounts": []map[string]any{{"Type": "volume", "Source": "dm-" + w.ID, "Target": w.Spec.DataPath}},
			"LogConfig": map[string]any{"Type": "json-file", "Config": map[string]string{"max-size": "10m", "max-file": "3"}},
		},
	}
	err := d.json(ctx, "POST", "/containers/create?name=dm-"+w.ID, config, nil)
	// 名称冲突可能来自上次成功但响应丢失；后续 inspect 必须再次验证归属。
	if isStatus(err, 409) {
		return nil
	}
	return err
}

// Apply 幂等收敛一个修订。删除只移除核实归属的容器，永不删除数据卷。
func (d *Docker) Apply(ctx context.Context, w Workload) (string, error) {
	if err := validate(w); err != nil {
		return "", err
	}
	container, err := d.inspect(ctx, w)
	if w.DesiredState == "deleted" {
		if isStatus(err, 404) {
			return "deleted", nil
		}
		if err != nil {
			return "", err
		}
		if container.State.Running {
			if err = d.json(ctx, "POST", "/containers/"+container.ID+"/stop?t=30", nil, nil); err != nil && !isStatus(err, 404) {
				return "", err
			}
		}
		err = d.json(ctx, "DELETE", "/containers/"+container.ID+"?v=false", nil, nil)
		if err != nil && !isStatus(err, 404) {
			return "", err
		}
		// 删除响应成功后确认名称也消失，避免不明确的执行结果释放主控容量。
		_, err = d.inspect(ctx, w)
		if isStatus(err, 404) {
			return "deleted", nil
		}
		if err == nil {
			return "", errors.New("container still exists after deletion")
		}
		return "", err
	}
	if isStatus(err, 404) {
		if err = d.create(ctx, w); err != nil {
			return "", err
		}
		container, err = d.inspect(ctx, w)
	}
	if err != nil {
		return "", err
	}
	if w.DesiredState == "running" && !container.State.Running {
		err = d.json(ctx, "POST", "/containers/"+container.ID+"/start", nil, nil)
	}
	if w.DesiredState == "stopped" && container.State.Running {
		err = d.json(ctx, "POST", "/containers/"+container.ID+"/stop?t=30", nil, nil)
	}
	if err != nil {
		return "", err
	}
	container, err = d.inspect(ctx, w)
	if err != nil {
		return "", err
	}
	if container.State.Running != (w.DesiredState == "running") {
		return "", errors.New("container has not reached the requested power state")
	}
	if container.State.Running {
		for _, p := range w.Spec.Ports {
			key := fmt.Sprintf("%d/%s", p.ContainerPort, p.Protocol)
			ok := false
			for _, binding := range container.NetworkSettings.Ports[key] {
				if binding.HostPort == strconv.Itoa(p.HostPort) {
					ok = true
				}
			}
			if !ok {
				return "", errors.New("published ports do not match reserved ports")
			}
		}
	}
	return w.DesiredState, nil
}
