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
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const ownerLabel = "io.relay-cn.dockermanager.workload"
const specLabel = "io.relay-cn.dockermanager.spec"
const dockerAPI = "/v1.45"
const maxOpenFiles = 65_536
const startupWindow = 2 * time.Second
const dockerResponseHeaderTimeout = 60 * time.Second
const gracefulStopSeconds = 120
const gracefulStopTimeout = gracefulStopSeconds * time.Second
const gracefulStopMargin = 30 * time.Second
const dockerMutationTimeout = 2 * time.Minute

// Docker 仅通过本机 Unix socket 操作 Engine，持久记录结果不明的容器变更。
type Docker struct {
	client   *http.Client
	base     string
	api      string
	stateDir string
	diskMiB  int64
}

// NewDocker 创建本机客户端，不提供未加密 TCP 入口。
func NewDocker(socket string) (*Docker, error) {
	if !filepath.IsAbs(socket) {
		return nil, errors.New("Docker socket must be an absolute local path")
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "unix", socket)
	}, MaxIdleConnsPerHost: 4, ResponseHeaderTimeout: dockerResponseHeaderTimeout, IdleConnTimeout: 60 * time.Second}
	var disk int64
	if value := os.Getenv("DM_DISK_MIB"); value != "" {
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n < 0 || n > 1<<30 {
			return nil, errors.New("invalid DM_DISK_MIB")
		}
		disk = n
	}
	return &Docker{client: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("Docker redirects are not allowed") }}, base: "http://docker", stateDir: "/var/lib/dockermanager-agent/pending", diskMiB: disk}, nil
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
	return d.requestWithClient(ctx, d.client, method, path, body)
}

func (d *Docker) requestWithClient(ctx context.Context, client *http.Client, method, path string, body any) (*http.Response, error) {
	var input io.Reader
	if body != nil {
		encoded, e := json.Marshal(body)
		if e != nil {
			return nil, e
		}
		input = bytes.NewReader(encoded)
	}
	api := d.api
	if api == "" {
		api = dockerAPI
	}
	if path == "/version" {
		api = ""
	}
	req, e := http.NewRequestWithContext(ctx, method, d.base+api+path, input)
	if e != nil {
		return nil, e
	}
	req.Header.Set("Content-Type", "application/json")
	res, e := client.Do(req)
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
	return d.jsonWithClient(ctx, d.client, method, path, body, out)
}

func (d *Docker) jsonWithClient(ctx context.Context, client *http.Client, method, path string, body, out any) error {
	r, e := d.requestWithClient(ctx, client, method, path, body)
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

// negotiate 在启动心跳之前确定双方支持的协议，不在运行中的请求间切换版本。
func (d *Docker) negotiate(ctx context.Context) error {
	var version struct{ APIVersion, MinAPIVersion string }
	if err := d.json(ctx, "GET", "/version", nil, &version); err != nil {
		return err
	}
	minor := func(value string) (int, error) {
		major, rest, ok := strings.Cut(value, ".")
		if !ok || major != "1" {
			return 0, errors.New("unsupported Docker API version")
		}
		return strconv.Atoi(rest)
	}
	maximum, err := minor(version.APIVersion)
	if err != nil {
		return err
	}
	minimum := 0
	if version.MinAPIVersion != "" {
		minimum, err = minor(version.MinAPIVersion)
		if err != nil {
			return err
		}
	}
	selected := min(maximum, 45)
	if selected < 41 || selected < minimum {
		return errors.New("Docker must support an API version between 1.41 and 1.45")
	}
	d.api = "/v1." + strconv.Itoa(selected)
	return nil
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

// resourceReady 只限制启动和资源变更，宿主能力退化时仍允许停止与删除。
func (d *Docker) resourceReady(ctx context.Context) error {
	var info struct{ MemoryLimit, SwapLimit, CPUCfsQuota, PidsLimit bool }
	if err := d.json(ctx, "GET", "/info", nil, &info); err != nil {
		return err
	}
	if !info.MemoryLimit || !info.SwapLimit || !info.CPUCfsQuota || !info.PidsLimit {
		return errors.New("Docker requires memory, swap, CPU quota and PID limit support")
	}
	return nil
}

type inspection struct {
	ID           string `json:"Id"`
	RestartCount int
	Config       struct{ Labels map[string]string } `json:"Config"`
	State        struct {
		Running    bool
		Paused     bool
		Restarting bool
		ExitCode   int
		OOMKilled  bool
		StartedAt  string
	} `json:"State"`
	HostConfig struct {
		Memory     int64
		MemorySwap int64
		NanoCPUs   int64
	} `json:"HostConfig"`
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

type dockerVolume struct {
	Name, Driver, Scope, Mountpoint, CreatedAt string
	Labels, Options                            map[string]string
}

// 只允许显式提供新卷标签的调用方在查卷返回 404 时创建，随后重新确认实际归属。
func (d *Docker) volume(ctx context.Context, w Workload, createLabels map[string]string) (dockerVolume, error) {
	name := "dm-" + w.ID
	var volume dockerVolume
	err := d.json(ctx, "GET", "/volumes/"+name, nil, &volume)
	if createLabels != nil && isStatus(err, 404) {
		if err = d.json(ctx, "POST", "/volumes/create", map[string]any{"Name": name, "Labels": createLabels}, nil); err != nil {
			return dockerVolume{}, err
		}
		err = d.json(ctx, "GET", "/volumes/"+name, nil, &volume)
	}
	if err != nil {
		return dockerVolume{}, err
	}
	if volume.Labels[ownerLabel] != w.ID {
		return dockerVolume{}, errors.New("data volume is not owned by this workload")
	}
	return volume, nil
}

func (d *Docker) pull(ctx context.Context, image string) error {
	if err := requirePinnedImage(image); err != nil {
		return err
	}
	// 镜像固定为内容摘要；已验证的本地缓存无需再次访问仓库，避免重启依赖外网。
	var cached struct{ RepoDigests []string }
	err := d.json(ctx, "GET", "/images/"+url.PathEscape(image)+"/json", nil, &cached)
	if err == nil {
		for _, digest := range cached.RepoDigests {
			if digest == image {
				return nil
			}
		}
	}
	if err != nil && !isStatus(err, 404) {
		return err
	}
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

func (d *Docker) create(ctx context.Context, w Workload, current func() error, restored *restoredVolume) error {
	if err := d.pull(ctx, w.Spec.Image); err != nil {
		return err
	}
	// 拉取可能耗时数分钟，必须重新读取意图，防止取消后仍创建和启动。
	if err := current(); err != nil {
		return err
	}
	mount := map[string]any{"Type": "volume", "Source": "dm-" + w.ID, "Target": w.Spec.DataPath}
	if restored != nil || w.Spec.DiskMiB > 0 {
		// 空存档不能被镜像默认文件填充。
		mount["VolumeOptions"] = map[string]bool{"NoCopy": true}
		if restored == nil {
			if _, err := d.localVolume(ctx, w, map[string]string{ownerLabel: w.ID}); err != nil {
				return err
			}
		}
	} else if _, err := d.volume(ctx, w, map[string]string{ownerLabel: w.ID}); err != nil {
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
	resources := w.resources()
	config := map[string]any{
		"Image": w.Spec.Image, "Cmd": w.Spec.Command, "Env": env, "Labels": labelsFor(w), "ExposedPorts": exposed, "OpenStdin": true, "Tty": false,
		"HostConfig": map[string]any{
			"Memory": resources.MemoryMiB * 1024 * 1024, "MemorySwap": resources.MemoryMiB * 1024 * 1024, "NanoCpus": resources.CPUMillis * 1_000_000, "PidsLimit": 512,
			"CapDrop": []string{"ALL"}, "SecurityOpt": []string{"no-new-privileges:true"}, "RestartPolicy": map[string]string{"Name": "unless-stopped"},
			"PortBindings": bindings, "Mounts": []map[string]any{mount},
			"Ulimits": []map[string]any{{"Name": "nofile", "Soft": maxOpenFiles, "Hard": maxOpenFiles}},
			// 日志积压时允许 Docker 丢弃新消息，避免慢盘反压游戏进程。
			"LogConfig": map[string]any{"Type": "json-file", "Config": map[string]string{
				"max-size": "10m", "max-file": "3", "mode": "non-blocking", "max-buffer-size": "1m",
			}},
		},
	}
	var result struct{ Warnings []string }
	if err := current(); err != nil {
		return err
	}
	if restored != nil {
		volume, err := d.checkRestoredVolume(ctx, w, restored)
		if err != nil {
			return err
		}
		if volume.CreatedAt != restored.CreatedAt {
			return errors.New("restored volume changed during image pull")
		}
	}
	err := d.mutate(ctx, w, "create", "POST", "/containers/create?name=dm-"+w.ID, config, &result)
	// 名称冲突可能来自上次成功但响应丢失；后续 inspect 必须再次验证归属。
	if isStatus(err, 409) {
		return nil
	}
	if err == nil && len(result.Warnings) != 0 {
		return errors.New("Docker returned warnings while enforcing container limits")
	}
	return err
}

// stopPath 为正常关服留出足够时间保存较大的世界；强制停止仍立即发送 SIGKILL。
func stopPath(w Workload, id string) string {
	timeout := gracefulStopSeconds
	if w.ForceStopRevision == w.Revision {
		timeout = 0
	}
	return "/containers/" + id + "/stop?t=" + strconv.Itoa(timeout)
}

// Apply 幂等收敛一个修订。删除只移除核实归属的容器，永不删除数据卷。
func (d *Docker) Apply(ctx context.Context, w Workload) (string, error) {
	return d.apply(ctx, w, func() error { return ctx.Err() })
}

func (d *Docker) apply(ctx context.Context, w Workload, current func() error) (string, error) {
	if err := validate(w); err != nil {
		return "", err
	}
	container, err := d.inspect(ctx, w)
	if pendingErr := d.recoverMutation(w, container, err); pendingErr != nil {
		return "", pendingErr
	}
	if w.DesiredState == "deleted" {
		if isStatus(err, 404) {
			return "deleted", errors.Join(d.clearRestarted(w.ID), d.clearCrash(w.ID))
		}
		if err != nil {
			return "", err
		}
		if container.State.Running {
			if err = d.mutate(ctx, w, "stop", "POST", stopPath(w, container.ID), nil, nil); err != nil && !isStatus(err, 404) {
				return "", err
			}
		}
		err = d.mutate(ctx, w, "delete", "DELETE", "/containers/"+container.ID+"?v=false", nil, nil)
		if err != nil && !isStatus(err, 404) {
			return "", err
		}
		// 删除响应成功后确认名称也消失，避免不明确的执行结果释放主控容量。
		_, err = d.inspect(ctx, w)
		if isStatus(err, 404) {
			return "deleted", errors.Join(d.clearRestarted(w.ID), d.clearCrash(w.ID))
		}
		if err == nil {
			return "", errors.New("container still exists after deletion")
		}
		return "", err
	}
	if isStatus(err, 404) {
		if w.DesiredState == "stopped" {
			return "stopped", nil
		}
		if protected, protectErr := d.crashProtected(w); protectErr != nil || protected {
			return "", errors.Join(errCrashProtected, protectErr)
		}
		if err = d.resourceReady(ctx); err != nil {
			return "", err
		}
		if err = d.create(ctx, w, current, nil); err != nil {
			return "", err
		}
		container, err = d.inspect(ctx, w)
	}
	if err != nil {
		return "", err
	}
	if w.DesiredState == "running" {
		if err = d.guardCrashes(ctx, w, container, current); err != nil {
			return "", err
		}
	}
	// 停止不能被资源更新失败挡住，否则到期实例可能继续运行。
	if w.DesiredState == "stopped" && container.State.Running {
		if err = d.mutate(ctx, w, "stop", "POST", stopPath(w, container.ID), nil, nil); err != nil {
			return "", err
		}
	}
	if w.DesiredState == "running" && w.Spec.DiskMiB > 0 {
		if err = d.guardQuota(ctx, w, container, current); err != nil {
			return "", err
		}
	}
	target := w.resources()
	if !container.matchesResources(target) {
		if err = current(); err != nil {
			return "", err
		}
		if err = d.resourceReady(ctx); err != nil {
			return "", err
		}
		var result struct{ Warnings []string }
		err = d.mutate(ctx, w, "update", "POST", "/containers/"+container.ID+"/update", map[string]any{
			"Memory": target.MemoryMiB * 1024 * 1024, "MemorySwap": target.MemoryMiB * 1024 * 1024,
			"NanoCpus": target.CPUMillis * 1_000_000,
		}, &result)
		if err != nil {
			return "", err
		}
		if len(result.Warnings) != 0 {
			return "", errors.New("Docker could not enforce requested resources")
		}
		container, err = d.inspect(ctx, w)
		if err != nil {
			return "", err
		}
		if !container.matchesResources(target) {
			return "", errors.New("Docker resource limits do not match reservation")
		}
	}
	if w.DesiredState == "running" && w.RestartRevision == w.Revision {
		done, doneErr := d.restartDone(w)
		if doneErr != nil {
			return "", doneErr
		}
		if !done {
			if container.State.Running {
				if err = current(); err != nil {
					return "", err
				}
				if err = d.mutate(ctx, w, "stop", "POST", stopPath(w, container.ID), nil, nil); err != nil {
					return "", err
				}
				if container, err = d.inspect(ctx, w); err != nil {
					return "", err
				}
				if container.State.Running {
					return "", errors.New("container still running after restart stop")
				}
			}
			// 先确认旧进程已停止并落盘，再走幂等启动。丢失启动回执也不会再次停服。
			if err = d.markRestarted(w); err != nil {
				return "", err
			}
		}
	}
	if w.DesiredState == "running" && !container.State.Running {
		if err = current(); err != nil {
			return "", err
		}
		if err = d.resourceReady(ctx); err != nil {
			return "", err
		}
		err = d.mutate(ctx, w, "start", "POST", "/containers/"+container.ID+"/start", nil, nil)
	}
	if err != nil {
		return "", err
	}
	container, err = d.inspect(ctx, w)
	if err != nil {
		return "", err
	}
	if err := container.verifyApplied(w); err != nil {
		return "", err
	}
	return w.DesiredState, nil
}

// 配额丢失时先按正常停服流程保存数据。控制面或引擎身份不明时禁止操作容器。
func (d *Docker) guardQuota(ctx context.Context, w Workload, c inspection, current func() error) error {
	volume, err := d.inspectLocalVolume(ctx, w, nil)
	if err != nil {
		// Docker 查询失败不能证明配额失效，拒绝确认本次修订，等待下次复核。
		return err
	}
	err = d.volumeQuota(volume, w.Spec.DiskMiB, false)
	if err == nil || !c.State.Running {
		return err
	}
	if e := current(); e != nil {
		return errors.Join(err, e)
	}
	return errors.Join(err, d.mutate(ctx, w, "stop", "POST", stopPath(w, c.ID), nil, nil))
}

// Docker 暂停或自动重启时仍可能标记 Running，停止和迁移仍需按原始标志防止双写。
func (c inspection) gameRunning() bool {
	return c.State.Running && !c.State.Paused && !c.State.Restarting
}

func (container inspection) verifyApplied(w Workload) error {
	if w.DesiredState == "running" && !container.gameRunning() {
		if container.State.Paused {
			return errors.New("container is paused")
		}
		return fmt.Errorf("container not running: restarting=%t exitCode=%d oomKilled=%t restartCount=%d",
			container.State.Restarting, container.State.ExitCode, container.State.OOMKilled, container.RestartCount)
	}
	if w.DesiredState == "stopped" && container.State.Running {
		return errors.New("container has not reached the requested power state")
	}
	if !container.matchesResources(w.resources()) {
		return errors.New("Docker resource limits do not match reservation")
	}
	if container.State.Running {
		// 镜像的 EXPOSE 可能产生空条目，只核对实际发布的绑定。
		published := 0
		for _, bindings := range container.NetworkSettings.Ports {
			published += len(bindings)
		}
		if published != len(w.Spec.Ports) {
			return errors.New("published port count does not match reservation")
		}
		for _, p := range w.Spec.Ports {
			key := fmt.Sprintf("%d/%s", p.ContainerPort, p.Protocol)
			bindings := container.NetworkSettings.Ports[key]
			if len(bindings) != 1 || bindings[0].HostIP != "0.0.0.0" || bindings[0].HostPort != strconv.Itoa(p.HostPort) {
				return errors.New("published ports do not match reserved ports")
			}
		}
	}
	return nil
}

// 刚启动的进程可能立即退出。只为新进程补足观察时间，重启后不能沿用旧进程的运行时长。
func (d *Docker) reportResources(ctx context.Context, w Workload, c inspection, requestedAt time.Time) (*Resources, error) {
	if err := c.verifyApplied(w); err != nil {
		return nil, err
	}
	if w.DesiredState == "running" {
		started, err := time.Parse(time.RFC3339Nano, c.State.StartedAt)
		if err != nil || started.IsZero() || started.After(time.Now()) {
			return nil, errors.New("invalid container start time")
		}
		// 响应延迟不代表进程仍存活，观察期内发出的请求必须在期满后重新取证。
		if deadline := started.Add(startupWindow); requestedAt.Before(deadline) {
			if remaining := time.Until(deadline); remaining > 0 && !wait(ctx, remaining) {
				return nil, ctx.Err()
			}
			next, err := d.inspect(ctx, w)
			if err != nil {
				return nil, err
			}
			if err = next.verifyApplied(w); err != nil {
				return nil, err
			}
			if next.ID != c.ID || next.State.StartedAt != c.State.StartedAt {
				return nil, errors.New("container process changed during startup")
			}
			c = next
		}
	}
	return &Resources{CPUMillis: c.HostConfig.NanoCPUs / 1_000_000, MemoryMiB: c.HostConfig.Memory / (1024 * 1024)}, nil
}

func (c inspection) matchesResources(r Resources) bool {
	return c.HostConfig.Memory == r.MemoryMiB*1024*1024 && c.HostConfig.MemorySwap == r.MemoryMiB*1024*1024 && c.HostConfig.NanoCPUs == r.CPUMillis*1_000_000
}
