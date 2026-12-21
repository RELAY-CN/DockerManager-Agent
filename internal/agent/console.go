package agent

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	maxConsoleInput  = 8 << 10
	maxConsoleOutput = 512 << 10
	maxConsoleHeader = 64 << 10
)

// AttachConsole 只连接已核实归属且正在运行的容器；它不提供 exec 或 shell 能力。
func (d *Docker) AttachConsole(ctx context.Context, w Workload, input io.Reader, output io.Writer) error {
	return d.attachConsole(ctx, w, input, output, false)
}

// SendConsoleCommand 只向游戏主进程发送一行输入；返回不代表游戏已经执行该命令。
func (d *Docker) SendConsoleCommand(ctx context.Context, w Workload, input []byte) error {
	if len(input) == 0 || len(input) >= maxConsoleInput || strings.ContainsAny(string(input), "\x00\r\n") {
		return errors.New("console command must be one nonempty line of at most 8191 bytes")
	}
	return d.attachConsole(ctx, w, strings.NewReader(string(input)+"\n"), io.Discard, true)
}

func (d *Docker) attachConsole(ctx context.Context, w Workload, input io.Reader, output io.Writer, sendOnly bool) error {
	if output == nil {
		return errors.New("console output writer is required")
	}
	container, err := d.inspect(ctx, w)
	if err != nil {
		return err
	}
	if !container.gameRunning() {
		return errors.New("console requires a running container")
	}
	inputBytes, err := readConsoleInput(input)
	if err != nil {
		return err
	}

	conn, target, err := d.consoleConn(ctx, container.ID)
	if err != nil {
		return err
	}
	defer conn.Close()
	cancelDone := make(chan struct{})
	defer close(cancelDone)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-cancelDone:
		}
	}()

	request := "POST " + target + " HTTP/1.1\r\n" +
		"Host: docker\r\n" +
		"Connection: Upgrade\r\n" +
		"Upgrade: tcp\r\n" +
		"Content-Length: 0\r\n\r\n"
	if _, err = io.WriteString(conn, request); err != nil {
		return fmt.Errorf("send Docker attach request: %w", err)
	}
	reader := bufio.NewReader(conn)
	if err = readConsoleUpgrade(reader); err != nil {
		return err
	}
	if len(inputBytes) != 0 {
		if _, err = io.Copy(conn, strings.NewReader(string(inputBytes))); err != nil {
			return fmt.Errorf("send console input: %w", err)
		}
	}
	if sendOnly {
		return nil
	}
	return copyConsoleOutput(reader, output)
}

// ConsoleLogs 读取有限日志快照，绝不占用无限的 Docker follow 连接。
func (d *Docker) ConsoleLogs(ctx context.Context, w Workload, since string, output io.Writer) error {
	query := url.Values{"stdout": {"1"}, "stderr": {"1"}, "timestamps": {"1"}, "tail": {"200"}, "follow": {"0"}}
	if since != "" {
		cursor, err := time.Parse(time.RFC3339Nano, since)
		if err != nil {
			return errors.New("invalid console log cursor")
		}
		// Engine API 使用 Unix 秒和纳秒。保留完整精度，浏览器才能按边界日志去重。
		query.Set("since", fmt.Sprintf("%d.%09d", cursor.Unix(), cursor.Nanosecond()))
	}
	container, err := d.inspect(ctx, w)
	if err != nil {
		return err
	}
	response, err := d.request(ctx, "GET", "/containers/"+url.PathEscape(container.ID)+"/logs?"+query.Encode(), nil)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	return copyConsoleOutput(bufio.NewReader(response.Body), output)
}

func readConsoleInput(input io.Reader) ([]byte, error) {
	if input == nil {
		return nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(input, maxConsoleInput+1))
	if err != nil {
		return nil, fmt.Errorf("read console input: %w", err)
	}
	if len(data) > maxConsoleInput {
		return nil, fmt.Errorf("console input exceeds %d bytes", maxConsoleInput)
	}
	return data, nil
}

func (d *Docker) consoleConn(ctx context.Context, id string) (net.Conn, string, error) {
	base, err := url.Parse(d.base)
	if err != nil || base.Host == "" {
		return nil, "", errors.New("invalid Docker endpoint")
	}
	api := d.api
	if api == "" {
		api = dockerAPI
	}
	target := api + "/containers/" + url.PathEscape(id) + "/attach?stdin=1&stdout=1&stderr=1&stream=1"
	var dial func(context.Context, string, string) (net.Conn, error)
	if d.client != nil {
		if transport, ok := d.client.Transport.(*http.Transport); ok && transport.DialContext != nil {
			dial = transport.DialContext
		}
	}
	var conn net.Conn
	if dial != nil {
		// NewDocker 的 DialContext 固定连接 Unix socket；测试客户端则按 base.Host 连接 TCP。
		conn, err = dial(ctx, "tcp", base.Host)
	} else {
		conn, err = (&net.Dialer{}).DialContext(ctx, "tcp", base.Host)
	}
	if err != nil {
		return nil, "", fmt.Errorf("connect Docker socket: %w", err)
	}
	return conn, target, nil
}

func readConsoleUpgrade(reader *bufio.Reader) error {
	var size int
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return fmt.Errorf("read Docker attach response: %w", err)
		}
		size += len(line)
		if size > maxConsoleHeader {
			return errors.New("Docker attach response headers exceed limit")
		}
		if size == len(line) {
			parts := strings.Fields(line)
			if len(parts) < 2 || !strings.HasPrefix(parts[0], "HTTP/") {
				return errors.New("invalid Docker attach response")
			}
			status, parseErr := strconv.Atoi(parts[1])
			if parseErr != nil || status != http.StatusSwitchingProtocols {
				if parseErr != nil {
					return errors.New("invalid Docker attach response status")
				}
				return &dockerError{status: status, message: "attach requires HTTP 101 upgrade"}
			}
		}
		if line == "\r\n" || line == "\n" {
			return nil
		}
	}
}

func copyConsoleOutput(reader *bufio.Reader, output io.Writer) error {
	var total int
	var header [8]byte
	for {
		n, err := io.ReadFull(reader, header[:])
		if err == io.EOF && n == 0 {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read Docker console frame: %w", err)
		}
		frameLength := binary.BigEndian.Uint32(header[4:])
		if (header[0] != 1 && header[0] != 2) || header[1] != 0 || header[2] != 0 || header[3] != 0 {
			return errors.New("invalid Docker console frame header")
		}
		if uint64(frameLength) > uint64(maxConsoleOutput-total) {
			return fmt.Errorf("console output exceeds %d bytes", maxConsoleOutput)
		}
		length := int(frameLength)
		if length == 0 {
			continue
		}
		payload := make([]byte, length)
		if _, err = io.ReadFull(reader, payload); err != nil {
			return fmt.Errorf("read Docker console payload: %w", err)
		}
		written, err := output.Write(payload)
		if err != nil {
			return fmt.Errorf("write console output: %w", err)
		}
		if written != len(payload) {
			return io.ErrShortWrite
		}
		total += written
	}
}
