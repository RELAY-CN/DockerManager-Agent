package agent

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func (r *Runner) managerEpoch(ctx context.Context) (*string, error) {
	if epoch := r.epoch.Load(); epoch != nil {
		return epoch, nil
	}
	req, err := http.NewRequestWithContext(ctx, "GET", r.url+"/api/v1/agent/challenge", nil)
	if err != nil {
		return nil, err
	}
	res, err := r.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, &managerError{status: res.StatusCode}
	}
	epoch := res.Header.Get("X-DM-Epoch")
	if len(res.Header.Values("X-DM-Epoch")) != 1 || !idPattern.MatchString(epoch) {
		return nil, errors.New("manager did not provide a valid signing challenge")
	}
	r.epoch.CompareAndSwap(nil, &epoch)
	return r.epoch.Load(), nil
}

// DM2 签名覆盖实际发送的路径、查询、能力头和请求体。私钥只在本地使用。
func (r *Runner) doSigned(client *http.Client, req *http.Request, data []byte) (*http.Response, error) {
	epoch, err := r.managerEpoch(req.Context())
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	for attempt := 0; ; attempt++ {
		var random [16]byte
		if _, err := rand.Read(random[:]); err != nil {
			return nil, err
		}
		nonce := hex.EncodeToString(random[:])
		prefix := "DM2 " + strings.Join([]string{r.nodeID, *epoch, strconv.FormatInt(time.Now().Unix(), 10), nonce}, ":")
		message := strings.Join([]string{prefix, req.Method, req.URL.RequestURI(), req.Header.Get("Content-Type"),
			req.Header.Get("X-DM-Backups"), req.Header.Get("X-DM-Disk-MiB"), hex.EncodeToString(sum[:])}, "\n")
		req.Header.Set("Authorization", prefix+":"+hex.EncodeToString(ed25519.Sign(r.signingKey, []byte(message))))
		res, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		next := res.Header.Get("X-DM-Epoch")
		// 仅在主控明确拒绝旧 epoch 时补签一次，网络错误和普通 401 均不重发命令。
		if attempt == 0 && res.StatusCode == http.StatusUnauthorized && len(res.Header.Values("X-DM-Epoch")) == 1 &&
			next != *epoch && idPattern.MatchString(next) {
			res.Body.Close()
			r.epoch.CompareAndSwap(epoch, &next)
			epoch = r.epoch.Load()
			req = req.Clone(req.Context())
			req.Body, err = req.GetBody()
			if err != nil {
				return nil, err
			}
			continue
		}
		if res.StatusCode >= 200 && res.StatusCode < 300 &&
			(len(res.Header.Values("X-DM-Nonce")) != 1 || res.Header.Get("X-DM-Nonce") != nonce) {
			res.Body.Close()
			return nil, errors.New("manager response does not match request nonce")
		}
		return res, nil
	}
}
