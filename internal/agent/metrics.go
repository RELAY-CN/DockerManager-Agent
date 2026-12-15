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
	container, startedAt string
	revision, total      uint64
	read                 time.Time
}

type metricSampler struct {
	supported atomic.Bool
	jobs      chan []Workload
	mu        sync.Mutex
	pending   map[string]pendingMetrics
	baseline  map[string]cpuBaseline
	cursor    string
}

type pendingMetrics struct {
	value     workloadMetrics
	collected time.Time
}

const (
	metricsRoundTimeout  = 8 * time.Second
	metricsSampleTimeout = 2 * time.Second
)

// 同一读数只上报一次，连接恢复后不能把积压的样本当作当前值。
func (s *metricSampler) take() []workloadMetrics {
	s.mu.Lock()
	pending := s.pending
	s.pending = nil
	s.mu.Unlock()
	if !s.supported.Load() {
		return nil
	}
	now := time.Now()
	var batch []workloadMetrics
	for _, sample := range pending {
		if now.Sub(sample.collected) <= 10*time.Second {
			batch = append(batch, sample.value)
		}
	}
	return batch
}

func (r *Runner) sampleMetrics(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case workloads := <-r.metrics.jobs:
			round, cancel := context.WithTimeout(ctx, metricsRoundTimeout)
			r.sampleBatch(round, workloads)
			cancel()
		}
	}
}

func (r *Runner) sampleBatch(ctx context.Context, workloads []Workload) {
	s := &r.metrics
	previous := s.baseline
	next := make(map[string]cpuBaseline)
	eligible := make([]*Workload, 0, len(workloads))
	start := 0
	// 主控按 ID 升序分页。即使上次最后派发的实例已删除，也能从它的后继继续。
	for i := range workloads {
		w := &workloads[i]
		if w.DesiredState != "running" || w.ObservedState != "running" || w.Revision != w.ObservedRevision || !idPattern.MatchString(w.ID) {
			continue
		}
		eligible = append(eligible, w)
		if w.ID <= s.cursor {
			start = len(eligible)
		}
		if old, ok := previous[w.ID]; ok && old.revision == w.Revision {
			next[w.ID] = old
		}
	}
	s.mu.Lock()
	for id := range s.pending {
		if _, ok := next[id]; !ok {
			delete(s.pending, id)
		}
	}
	s.mu.Unlock()

	var workers sync.WaitGroup
	jobs := make(chan *Workload)
	for range min(8, len(eligible)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for w := range jobs {
				check, cancel := context.WithTimeout(ctx, metricsSampleTimeout)
				value, baseline, ok, err := r.docker.sample(check, *w, previous[w.ID])
				cancel()
				if err != nil {
					slog.Debug("container metrics unavailable", "workloadId", w.ID, "error", err)
				}
				// 读完即发布，心跳无需等待同轮其他容器。失败后重新建立基准。
				s.mu.Lock()
				if err != nil {
					delete(next, w.ID)
				} else {
					next[w.ID] = baseline
				}
				if ok {
					if s.pending == nil {
						s.pending = make(map[string]pendingMetrics)
					}
					s.pending[w.ID] = pendingMetrics{value: value, collected: time.Now()}
				} else {
					delete(s.pending, w.ID)
				}
				s.mu.Unlock()
			}
		}()
	}
	// 给最后一批保留单次请求的完整预算，避免固定位置每轮都被总时限截断。
	dispatch, cancel := context.WithTimeout(ctx, metricsRoundTimeout-metricsSampleTimeout)
	defer cancel()
send:
	for i := 0; i < len(eligible) && dispatch.Err() == nil; i++ {
		w := eligible[(start+i)%len(eligible)]
		select {
		case jobs <- w:
			s.cursor = w.ID
		case <-dispatch.Done():
			break send
		}
	}
	close(jobs)
	workers.Wait()
	s.baseline = next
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
	if stats.Read.IsZero() || stats.CPU.Usage.Total == nil || stats.Memory.Usage == nil || len(stats.Networks) == 0 {
		return value, cpuBaseline{}, false, errors.New("incomplete docker stats")
	}
	next := cpuBaseline{container: c.ID, startedAt: c.State.StartedAt, revision: w.Revision, total: *stats.CPU.Usage.Total, read: stats.Read}
	elapsed := next.read.Sub(prev.read)
	// 单次读取没有可靠的 precpu_stats。重建、重启或计数回退后先建立新基准。
	if prev.container != next.container || prev.startedAt != next.startedAt || prev.revision != w.Revision || elapsed <= 0 || elapsed > 30*time.Second || next.total < prev.total {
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
