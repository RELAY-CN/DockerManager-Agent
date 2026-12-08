package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"path"
	"strings"
)

const fileChunkSize = 192 << 10
const maxFileSize = 100 << 20

// FileRequest 使用卷内相对路径和有界数据块；不接受主机路径或可执行命令。
type FileRequest struct {
	Operation string `json:"operation"`
	Path      string `json:"path"`
	Target    string `json:"target,omitempty"`
	Offset    int64  `json:"offset,omitempty"`
	Total     int64  `json:"total,omitempty"`
	SHA256    string `json:"sha256,omitempty"`
	Data      []byte `json:"data,omitempty"`
	Version   string `json:"version,omitempty"`
}

type FileEntry struct {
	Name     string `json:"name"`
	Size     int64  `json:"size"`
	IsFile   bool   `json:"isFile"`
	Modified string `json:"modified"`
}

type FileResult struct {
	Entries []FileEntry `json:"entries,omitempty"`
	Data    []byte      `json:"data,omitempty"`
	Size    int64       `json:"size"`
	EOF     bool        `json:"eof"`
	Version string      `json:"version,omitempty"`
}

func filePath(value string) (string, error) {
	if value == "" || value == "." {
		return ".", nil
	}
	if len(value) > 2048 || strings.ContainsAny(value, "\\\x00\r\n") || strings.HasPrefix(value, "/") {
		return "", errors.New("file path must be relative to the data volume")
	}
	for _, part := range strings.Split(value, "/") {
		if part == "" || part == "." || part == ".." || len(part) > 255 || strings.HasPrefix(part, ".dm-upload-") {
			return "", errors.New("invalid file path component")
		}
	}
	return path.Clean(value), nil
}

// Files 只操作 Docker 核实为本工作负载所有的默认 local 卷。
func (d *Docker) Files(ctx context.Context, w Workload, payload []byte) ([]byte, error) {
	var request FileRequest
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return nil, err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("expected one file request")
	}
	if len(request.Data) > fileChunkSize || request.Offset < 0 || request.Total < 0 || request.Total > maxFileSize {
		return nil, errors.New("file transfer exceeds limit")
	}
	var err error
	request.Path, err = filePath(request.Path)
	if err != nil {
		return nil, err
	}
	if request.Target != "" {
		request.Target, err = filePath(request.Target)
		if err != nil {
			return nil, err
		}
	}
	if err := validate(w); err != nil {
		return nil, err
	}
	mountpoint, err := d.volumePath(ctx, w)
	if err != nil {
		return nil, err
	}
	result, err := volumeFiles(ctx, mountpoint, request)
	if err != nil {
		return nil, err
	}
	return json.Marshal(result)
}

func (d *Docker) volumePath(ctx context.Context, w Workload) (string, error) {
	var volume struct {
		Name, Driver, Scope, Mountpoint string
		Labels, Options                 map[string]string
	}
	if err := d.json(ctx, "GET", "/volumes/dm-"+w.ID, nil, &volume); err != nil {
		return "", err
	}
	var info struct{ DockerRootDir string }
	if err := d.json(ctx, "GET", "/info", nil, &info); err != nil {
		return "", err
	}
	if volume.Name != "dm-"+w.ID || volume.Labels[ownerLabel] != w.ID || volume.Driver != "local" || volume.Scope != "local" || len(volume.Options) != 0 || !strings.HasPrefix(info.DockerRootDir, "/") || volume.Mountpoint != path.Join(info.DockerRootDir, "volumes", volume.Name, "_data") {
		return "", errors.New("file access requires an owned default local Docker volume")
	}
	return volume.Mountpoint, nil
}
