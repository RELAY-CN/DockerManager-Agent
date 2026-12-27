package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
)

func volumeDigest(ctx context.Context, root *os.File) (int64, string, error) {
	return digestVolumeTree(ctx, root, false)
}

func digestVolumeTree(ctx context.Context, root *os.File, resume bool) (int64, string, error) {
	if _, err := root.Seek(0, io.SeekStart); err != nil {
		return 0, "", err
	}
	var size archiveCounter
	hash := sha256.New()
	if err := writeVolume(ctx, root, io.MultiWriter(&size, hash), resume); err != nil {
		return 0, "", err
	}
	return int64(size), hex.EncodeToString(hash.Sum(nil)), nil
}

func (r *Runner) uploadArchive(ctx context.Context, path, archive string, size int64) error {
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
		if err = r.request(ctx, "POST", path+"/archive", map[string]any{"offset": offset, "data": buffer}, nil); err != nil {
			return err
		}
		offset += int64(len(buffer))
	}
	return nil
}

func (r *Runner) downloadArchive(ctx context.Context, path, archive string, size int64, checksum string) error {
	if size < 1024 || size > maxArchiveBytes || len(checksum) != 64 {
		return errors.New("invalid archive metadata")
	}
	f, err := os.OpenFile(archive, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = func() error {
		for offset := int64(0); offset < size; {
			var chunk struct {
				Offset int64
				Data   []byte
				Size   int64
			}
			if e := r.request(ctx, "GET", fmt.Sprintf("%s/archive?offset=%d", path, offset), nil, &chunk); e != nil {
				return e
			}
			if chunk.Offset != offset || chunk.Size != size || len(chunk.Data) == 0 || len(chunk.Data) > archiveChunkBytes || offset+int64(len(chunk.Data)) > size {
				return errors.New("invalid archive chunk")
			}
			if _, e := f.Write(chunk.Data); e != nil {
				return e
			}
			offset += int64(len(chunk.Data))
		}
		return f.Sync()
	}()
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	actual, hash, err := archiveDigest(archive)
	if err != nil {
		return err
	}
	if actual != size || hash != checksum {
		return errors.New("archive checksum mismatch")
	}
	return nil
}
