package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const maxArchiveBytes int64 = 10 << 30
const archiveChunkBytes = 256 << 10
const migrationLabel = "io.relay-cn.dockermanager.migration"

type migrationTask struct {
	ID           string   `json:"id"`
	State        string   `json:"state"`
	SourceNodeID string   `json:"sourceNodeId"`
	TargetNodeID string   `json:"targetNodeId"`
	Source       Workload `json:"source"`
	Target       Workload `json:"target"`
	ArchiveSize  int64    `json:"archiveSize"`
	SHA256       string   `json:"sha256"`
}

func (r *Runner) migrations(ctx context.Context) {
	var nextCleanup time.Time
	for ctx.Err() == nil {
		if time.Now().After(nextCleanup) {
			r.cleanupMigrationArchives(ctx)
			nextCleanup = time.Now().Add(time.Minute)
		}
		var tasks []migrationTask
		if err := r.request(ctx, "GET", "/migrations", nil, &tasks); err != nil {
			if ctx.Err() == nil {
				slog.Warn("migration poll failed", "error", err)
			}
		} else {
			for _, task := range tasks {
				if !idPattern.MatchString(task.ID) {
					slog.Error("invalid migration ID")
					continue
				}
				operation, cancel := context.WithTimeout(ctx, 2*time.Hour)
				err := r.executeMigration(operation, task)
				cancel()
				if err != nil && ctx.Err() == nil {
					slog.Error("migration paused; source volume retained", "migration", task.ID, "error", err)
					if e := r.request(ctx, "POST", "/migrations/"+task.ID+"/fail", map[string]string{"error": errorText(err)}, nil); e != nil {
						slog.Warn("migration failure receipt unconfirmed", "error", e)
					}
				}
			}
		}
		if !wait(ctx, 2*time.Second) {
			return
		}
	}
}

func (r *Runner) executeMigration(ctx context.Context, m migrationTask) error {
	if err := r.checkEngine(ctx); err != nil {
		return err
	}
	if err := validate(m.Source); err != nil {
		return err
	}
	if err := validate(m.Target); err != nil {
		return err
	}
	if m.Source.ID != m.Target.ID || m.Source.NodeID != m.SourceNodeID || m.Target.NodeID != m.TargetNodeID {
		return errors.New("migration identity mismatch")
	}
	// 导出会移除源容器，导入会写入新卷，任一端都必须先确认目标沿用原镜像。
	if m.Source.Spec.Image != m.Target.Spec.Image {
		return errors.New("migration image mismatch")
	}
	if err := requirePinnedImage(m.Target.Spec.Image); err != nil {
		return err
	}
	if err := os.MkdirAll(r.docker.stateDir, 0700); err != nil {
		return err
	}
	archive := filepath.Join(r.docker.stateDir, "migration-"+m.ID+".tar")
	source := m.State == "EXPORTING" && m.SourceNodeID == r.nodeID
	if source {
		if err := r.exportMigration(ctx, m, archive); err != nil {
			return err
		}
		size, checksum, err := archiveDigest(archive)
		if err != nil {
			return err
		}
		f, err := os.Open(archive)
		if err != nil {
			return err
		}
		defer f.Close()
		for offset := int64(0); offset < size; {
			buffer := make([]byte, min(int64(archiveChunkBytes), size-offset))
			if _, err = io.ReadFull(f, buffer); err != nil {
				return err
			}
			if err = r.request(ctx, "POST", "/migrations/"+m.ID+"/archive", map[string]any{"offset": offset, "data": buffer}, nil); err != nil {
				return err
			}
			offset += int64(len(buffer))
		}
		if err = r.request(ctx, "POST", "/migrations/"+m.ID+"/complete", map[string]any{"size": size, "sha256": checksum}, nil); err != nil {
			return err
		}
	} else if m.State == "IMPORTING" && m.TargetNodeID == r.nodeID {
		if m.ArchiveSize < 1024 || m.ArchiveSize > maxArchiveBytes || len(m.SHA256) != 64 {
			return errors.New("invalid migration archive metadata")
		}
		f, err := os.OpenFile(archive, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		err = func() error {
			defer f.Close()
			for offset := int64(0); offset < m.ArchiveSize; {
				var chunk struct {
					Offset int64
					Data   []byte
					Size   int64
				}
				if e := r.request(ctx, "GET", fmt.Sprintf("/migrations/%s/archive?offset=%d", m.ID, offset), nil, &chunk); e != nil {
					return e
				}
				if chunk.Offset != offset || chunk.Size != m.ArchiveSize || len(chunk.Data) == 0 || len(chunk.Data) > archiveChunkBytes || offset+int64(len(chunk.Data)) > m.ArchiveSize {
					return errors.New("invalid archive chunk")
				}
				if _, e := f.Write(chunk.Data); e != nil {
					return e
				}
				offset += int64(len(chunk.Data))
			}
			return f.Sync()
		}()
		if err != nil {
			return err
		}
		size, checksum, err := archiveDigest(archive)
		if err != nil {
			return err
		}
		if size != m.ArchiveSize || checksum != m.SHA256 {
			return errors.New("migration archive checksum mismatch")
		}
		if err = r.importMigration(ctx, m, archive); err != nil {
			return err
		}
		if err = r.request(ctx, "POST", "/migrations/"+m.ID+"/complete", map[string]any{"size": size, "sha256": checksum}, nil); err != nil {
			return err
		}
	} else {
		return errors.New("migration is not assigned to this node")
	}
	if err := os.Remove(archive); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// 回执丢失或进程重启后，只凭主控持久确认清理中转归档，源数据卷不在此范围。
func (r *Runner) cleanupMigrationArchives(ctx context.Context) {
	entries, err := os.ReadDir(r.docker.stateDir)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		slog.Warn("migration archive cleanup failed", "error", err)
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "migration-") || !strings.HasSuffix(name, ".tar") {
			continue
		}
		id := strings.TrimSuffix(strings.TrimPrefix(name, "migration-"), ".tar")
		if !idPattern.MatchString(id) {
			continue
		}
		var m migrationTask
		if err := r.request(ctx, "GET", "/migrations/"+id, nil, &m); err != nil {
			continue
		}
		confirmed := m.State == "COMPLETED" || m.State == "CUTOVER" || (m.SourceNodeID == r.nodeID && m.ArchiveSize > 0)
		if !confirmed {
			continue
		}
		if err := os.Remove(filepath.Join(r.docker.stateDir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			slog.Warn("migration archive cleanup failed", "migration", id, "error", err)
		}
	}
}

func archiveDigest(name string) (int64, string, error) {
	f, err := os.Open(name)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	hash := sha256.New()
	size, err := io.Copy(hash, io.LimitReader(f, maxArchiveBytes+1))
	if err != nil {
		return 0, "", err
	}
	if size > maxArchiveBytes {
		return 0, "", errors.New("migration exceeds 10 GiB archive limit")
	}
	return size, hex.EncodeToString(hash.Sum(nil)), nil
}

func (r *Runner) exportMigration(ctx context.Context, m migrationTask, archive string) error {
	unlock, err := r.lockControl(ctx, m.Source.ID)
	if err != nil {
		return err
	}
	defer unlock()
	w := m.Source
	container, err := r.docker.inspect(ctx, w)
	if err != nil && !isStatus(err, 404) {
		return err
	}
	if err == nil && container.State.Running {
		return errors.New("source container is still running")
	}
	volume, err := r.docker.localVolume(ctx, w, nil)
	if err != nil {
		return err
	}
	// 先完成本地归档，再删除源容器；响应丢失重试时复用同一归档，绝不重新读取活动数据。
	if _, err = os.Stat(archive); errors.Is(err, os.ErrNotExist) {
		partial := archive + ".part"
		if err = exportVolume(ctx, volume.Mountpoint, partial); err != nil {
			return err
		}
		if err = os.Rename(partial, archive); err != nil {
			return err
		}
		if err = r.docker.syncState(); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	deleted := w
	deleted.DesiredState = "deleted"
	if _, err = r.docker.Apply(ctx, deleted); err != nil {
		return err
	}
	return nil
}

// 持有实际解包或校验过的目录，防止同名卷在同一秒内重建后复用相同的 Docker 元数据。
type restoredVolume struct {
	dockerVolume
	root *os.File
}

func (d *Docker) checkRestoredVolume(ctx context.Context, w Workload, restored *restoredVolume) (dockerVolume, error) {
	volume, err := d.localVolume(ctx, w, nil)
	if err != nil {
		return dockerVolume{}, err
	}
	if volume.Mountpoint != restored.Mountpoint || volume.Labels[migrationLabel] != restored.Labels[migrationLabel] {
		return dockerVolume{}, errVolumeChanged
	}
	return volume, checkVolumeRoot(restored.root, volume.Mountpoint)
}

func (r *Runner) importMigration(ctx context.Context, m migrationTask, archive string) error {
	unlock, err := r.lockControl(ctx, m.Target.ID)
	if err != nil {
		return err
	}
	defer unlock()
	w := m.Target
	volume, err := r.docker.localVolume(ctx, w, map[string]string{ownerLabel: w.ID, migrationLabel: m.ID})
	if err != nil {
		return err
	}
	mountpoint := volume.Mountpoint
	original, err := volumeRoot(mountpoint)
	if err != nil {
		return err
	}
	defer original.Close()
	container, err := r.docker.inspect(ctx, w)
	if err != nil && !isStatus(err, 404) {
		return err
	}
	if err == nil && container.State.Running {
		return errors.New("target unexpectedly running before cutover")
	}
	// 仅本次迁移创建的空卷允许写入。回迁到保留卷时只读核对，空卷也不能被覆盖。
	restored := restoredVolume{dockerVolume: volume}
	if volume.Labels[migrationLabel] == m.ID {
		restored.root, err = importVolume(ctx, original, archive)
		// 只有单纯的非空卷可以进入只读核验，不能忽略同时发生的清理或同步错误。
		if err != nil && err != errTargetVolumeNotEmpty {
			return err
		}
	}
	if restored.root != nil {
		defer restored.root.Close()
		// 部分 local 驱动用 _data 的 ctime 报告 CreatedAt，原子交换后必须重新取基准。
		restored.dockerVolume, err = r.docker.checkRestoredVolume(ctx, w, &restored)
		if err != nil {
			return err
		}
	} else {
		// 卷内容才是恢复事实；独立标记无法证明卷未被重建，重试核对实际摘要。
		restored.root = original
		var size archiveCounter
		hash := sha256.New()
		if verifyErr := writeVolume(ctx, restored.root, io.MultiWriter(&size, hash)); verifyErr != nil {
			return fmt.Errorf("verify target volume: %w", verifyErr)
		}
		if int64(size) != m.ArchiveSize || hex.EncodeToString(hash.Sum(nil)) != m.SHA256 {
			return errors.New("retained data does not match migration archive; refusing to overwrite target volume")
		}
	}
	// 确认原空目录的移除落盘，重试也可能接续一次在交换后中断的恢复。
	parent, err := volumeRoot(filepath.Dir(mountpoint))
	if err != nil {
		return err
	}
	if err = errors.Join(parent.Sync(), parent.Close()); err != nil {
		return err
	}
	current := func() error {
		if err := r.checkEngine(ctx); err != nil {
			return err
		}
		var tasks []migrationTask
		if err := r.request(ctx, "GET", "/migrations", nil, &tasks); err != nil {
			return err
		}
		for _, task := range tasks {
			if task.ID == m.ID && task.State == "IMPORTING" {
				return nil
			}
		}
		return errors.New("migration no longer assigned")
	}
	container, err = r.docker.inspect(ctx, w)
	if isStatus(err, 404) {
		if err = r.docker.create(ctx, w, current, &restored); err != nil {
			return err
		}
		container, err = r.docker.inspect(ctx, w)
	}
	if err != nil {
		return err
	}
	if container.State.Running {
		return errors.New("target unexpectedly running before cutover")
	}
	stopped := w
	stopped.DesiredState = "stopped"
	if _, err = r.docker.apply(ctx, stopped, current); err != nil {
		return err
	}
	return checkVolumeRoot(restored.root, mountpoint)
}
