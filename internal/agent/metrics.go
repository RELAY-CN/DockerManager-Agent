package agent

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

type workloadMetrics struct {
	WorkloadID     string  `json:"workloadId"`
	Revision       uint64  `json:"revision"`
	CPUPercent     float64 `json:"cpuPercent"`
	MemoryBytes    uint64  `json:"memoryBytes"`
	NetworkRxBytes uint64  `json:"networkRxBytes"`
	NetworkTxBytes uint64  `json:"networkTxBytes"`
}

type cpuBaseline struct {
	container       string
	revision, total uint64
	read            time.Time
}

type metricSampler struct {
	supported atomic.Bool
	jobs      chan []Workload
	mu        sync.Mutex
	pending   []workloadMetrics
	collected time.Time
}

// 同一轮结果只发送一次，主控不可用时不把积压样本当成当前值。
func (s *metricSampler) take() []workloadMetrics {
	s.mu.Lock()
	defer s.mu.Unlock()
	batch := s.pending
	s.pending = nil
	if !s.supported.Load() || time.Since(s.collected) > 10*time.Second {
		return nil
	}
	return batch
}

func (r *Runner) sampleMetrics(ctx context.Context) {
	var previous map[string]cpuBaseline
	for {
		select {
		case <-ctx.Done():
			return
		case workloads := <-r.metrics.jobs:
			started := time.Now()
			round, cancel := context.WithTimeout(ctx, 8*time.Second)
			batch, next := r.docker.sampleBatch(round, workloads, previous)
			cancel()
			previous = next
			r.metrics.mu.Lock()
			r.metrics.pending, r.metrics.collected = batch, started
			r.metrics.mu.Unlock()
		}
	}
}

func (d *Docker) sampleBatch(ctx context.Context, workloads []Workload, previous map[string]cpuBaseline) ([]workloadMetrics, map[string]cpuBaseline) {
	next := make(map[string]cpuBaseline)
	var batch []workloadMetrics
	var workers sync.WaitGroup
	var mu sync.Mutex
	jobs := make(chan Workload)
	for range min(8, len(workloads)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for w := range jobs {
				check, cancel := context.WithTimeout(ctx, 2*time.Second)
				value, baseline, ok, err := d.sample(check, w, previous[w.ID])
				cancel()
				if err != nil {
					slog.Debug("container metrics unavailable", "workloadId", w.ID, "error", err)
					continue
				}
				mu.Lock()
				next[w.ID] = baseline
				if ok {
					batch = append(batch, value)
				}
				mu.Unlock()
			}
		}()
	}
	for _, w := range workloads {
		if ctx.Err() != nil {
			break
		}
		if w.DesiredState == "running" && w.ObservedState == "running" && w.Revision == w.ObservedRevision && idPattern.MatchString(w.ID) {
			jobs <- w
		}
	}
	close(jobs)
	workers.Wait()
	return batch, next
}

func (d *Docker) sample(ctx context.Context, w Workload, prev cpuBaseline) (workloadMetrics, cpuBaseline, bool, error) {
	var value workloadMetrics
	c, err := d.inspect(ctx, w)
	if err != nil {
		return value, cpuBaseline{}, false, err
	}
	if !c.State.Running {
		return value, cpuBaseline{}, false, errors.New("container not running")
	}
	var stats struct {
		Read time.Time
		CPU  struct {
			Usage struct {
				Total *uint64 `json:"total_usage"`
			} `json:"cpu_usage"`
		} `json:"cpu_stats"`
		Memory struct {
			Usage *uint64
			Stats map[string]uint64
		} `json:"memory_stats"`
		Networks map[string]struct {
			Rx *uint64 `json:"rx_bytes"`
			Tx *uint64 `json:"tx_bytes"`
		}
	}
	err = d.json(ctx, "GET", "/containers/"+url.PathEscape(c.ID)+"/stats?stream=false&one-shot=true", nil, &stats)
	if err != nil {
		return value, cpuBaseline{}, false, err
	}
	if stats.Read.IsZero() || stats.CPU.Usage.Total == nil || stats.Memory.Usage == nil || stats.Networks == nil {
		return value, cpuBaseline{}, false, errors.New("incomplete docker stats")
	}
	next := cpuBaseline{container: c.ID, revision: w.Revision, total: *stats.CPU.Usage.Total, read: stats.Read}
	elapsed := next.read.Sub(prev.read)
	// 单次读取没有可靠的 precpu_stats。重建、重启或计数回退后先建立新基准。
	if prev.container != next.container || prev.revision != w.Revision || elapsed <= 0 || elapsed > 30*time.Second || next.total < prev.total {
		return value, next, false, nil
	}
	value.WorkloadID, value.Revision = w.ID, w.Revision
	value.CPUPercent = 100 * float64(next.total-prev.total) / float64(elapsed)
	value.MemoryBytes = *stats.Memory.Usage
	// cgroup v1、v2 分别使用 total_inactive_file 和 inactive_file 扣除可回收缓存。
	cache, ok := stats.Memory.Stats["total_inactive_file"]
	if !ok {
		cache = stats.Memory.Stats["inactive_file"]
	}
	if cache < value.MemoryBytes {
		value.MemoryBytes -= cache
	}
	const maxBytes = 1 << 60
	for _, network := range stats.Networks {
		if network.Rx == nil || network.Tx == nil || *network.Rx > maxBytes-value.NetworkRxBytes || *network.Tx > maxBytes-value.NetworkTxBytes {
			return value, next, false, errors.New("invalid network counters")
		}
		value.NetworkRxBytes += *network.Rx
		value.NetworkTxBytes += *network.Tx
	}
	if value.CPUPercent > 102400 || value.MemoryBytes > maxBytes {
		return value, next, false, errors.New("invalid resource counters")
	}
	return value, next, true, nil
}
