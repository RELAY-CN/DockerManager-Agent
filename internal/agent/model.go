// Package agent 将控制面的期望状态收敛到本机 Docker，保留受管数据卷。
package agent

import (
	"errors"
	"regexp"
	"strings"
)

// Port 描述控制面预留的端口映射。
type Port struct {
	ContainerPort int    `json:"containerPort"`
	Protocol      string `json:"protocol"`
	HostPort      int    `json:"hostPort"`
}

// Spec 是控制面发放的不可变容器规格。
type Spec struct {
	Name        string            `json:"name"`
	NodeID      string            `json:"nodeId,omitempty"`
	ClusterID   string            `json:"clusterId,omitempty"`
	Image       string            `json:"image"`
	Command     []string          `json:"command,omitempty"`
	Env         map[string]string `json:"env,omitempty"`
	CPUMillis   int64             `json:"cpuMillis"`
	MemoryMiB   int64             `json:"memoryMiB"`
	DataPath    string            `json:"dataPath"`
	Ports       []Port            `json:"ports,omitempty"`
	BackupLimit int               `json:"backupLimit,omitempty"`
	DiskMiB     int64             `json:"diskMiB,omitempty"`
}

// Workload 包含当前期望修订，节点只回报自己观察到的结果。
type Workload struct {
	ID               string `json:"id"`
	Spec             Spec   `json:"spec"`
	NodeID           string `json:"nodeId"`
	DesiredState     string `json:"desiredState"`
	ObservedState    string `json:"observedState"`
	ObservedRevision uint64 `json:"observedRevision"`
	Revision         uint64 `json:"revision"`
	// RestartRevision 等于 Revision 时保持运行并重启一次容器。
	RestartRevision uint64 `json:"restartRevision,omitempty"`
	// ForceStopRevision 等于 Revision 时以零等待停止容器。
	ForceStopRevision uint64     `json:"forceStopRevision,omitempty"`
	Resources         *Resources `json:"resources,omitempty"`
}

// Resources 是控制面已预留的可变 CPU/内存目标，初始 Spec 用于身份核对。
type Resources struct {
	CPUMillis int64 `json:"cpuMillis"`
	MemoryMiB int64 `json:"memoryMiB"`
}

func (w Workload) resources() Resources {
	if w.Resources != nil {
		return *w.Resources
	}
	return Resources{CPUMillis: w.Spec.CPUMillis, MemoryMiB: w.Spec.MemoryMiB}
}

// Report 关联执行修订；迟到回执由主控拒绝。
type Report struct {
	DiskMiB   int64      `json:"diskMiB,omitempty"`
	Revision  uint64     `json:"revision"`
	State     string     `json:"state"`
	Error     string     `json:"error,omitempty"`
	Resources *Resources `json:"resources,omitempty"`
}

var idPattern = regexp.MustCompile(`^[a-f0-9]{32}$`)
var imagePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/@:-]{0,511}$`)
var pinnedImage = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/:-]{0,400}@sha256:[a-f0-9]{64}$`)
var envPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
var pathPattern = regexp.MustCompile(`^/(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_-]+$`)

// 仅新建和迁移要求与主控一致的固定摘要，已有容器按原规格核对归属并保留电源控制。
func requirePinnedImage(image string) error {
	if !pinnedImage.MatchString(image) {
		return errors.New("container creation requires an image pinned by SHA-256 digest")
	}
	return nil
}

func validate(w Workload) error {
	s := w.Spec
	if !idPattern.MatchString(w.ID) || w.Revision < 1 || (w.DesiredState != "running" && w.DesiredState != "stopped" && w.DesiredState != "deleted") {
		return errors.New("invalid workload identity or state")
	}
	// 历史规格即使不再允许创建，也必须能在核实归属后回收。
	if w.DesiredState == "deleted" {
		return nil
	}
	r := w.resources()
	if s.BackupLimit < 0 || s.BackupLimit > 20 {
		return errors.New("invalid backup limit")
	}
	if s.DiskMiB < 0 || s.DiskMiB > 16_777_216 {
		return errors.New("invalid disk quota")
	}
	if r.CPUMillis < s.CPUMillis || r.CPUMillis > 1_024_000 || r.MemoryMiB < s.MemoryMiB || r.MemoryMiB > 16_777_216 {
		return errors.New("invalid resource upgrade")
	}
	if !imagePattern.MatchString(s.Image) || s.CPUMillis < 100 || s.CPUMillis > 1_024_000 || s.MemoryMiB < 64 || s.MemoryMiB > 16_777_216 {
		return errors.New("invalid image or resource limit")
	}
	if !pathPattern.MatchString(s.DataPath) {
		return errors.New("invalid volume target")
	}
	for _, reserved := range []string{"/proc", "/sys", "/dev", "/etc"} {
		if s.DataPath == reserved || strings.HasPrefix(s.DataPath, reserved+"/") {
			return errors.New("volume target overlaps a system directory")
		}
	}
	if len(s.Env) > 100 || len(s.Command) > 100 || len(s.Ports) > 16 {
		return errors.New("specification exceeds limits")
	}
	for k, v := range s.Env {
		if !envPattern.MatchString(k) || len(v) > 8192 || strings.ContainsRune(v, 0) {
			return errors.New("invalid environment variable")
		}
	}
	for _, v := range s.Command {
		if len(v) > 8192 || strings.ContainsRune(v, 0) {
			return errors.New("invalid command argument")
		}
	}
	seen := map[int]bool{}
	containers := map[string]map[int]bool{"tcp": {}, "udp": {}}
	for _, p := range s.Ports {
		if p.HostPort < 1024 || p.HostPort > 65535 || p.ContainerPort < 1 || p.ContainerPort > 65535 || (p.Protocol != "tcp" && p.Protocol != "udp") || seen[p.HostPort] || containers[p.Protocol][p.ContainerPort] {
			return errors.New("invalid or duplicate port mapping")
		}
		seen[p.HostPort] = true
		containers[p.Protocol][p.ContainerPort] = true
	}
	return nil
}
