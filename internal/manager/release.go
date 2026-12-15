package manager

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"
)

const repository = "https://github.com/fastcat920/FC-Node"

type release struct {
	Tag       string `json:"tag_name"`
	Published string `json:"published_at"`
	Target    string `json:"target_commitish"`
}

func get(ctx context.Context, url string, max int64) ([]byte, error) {
	if !strings.HasPrefix(url, "https://") {
		return nil, errors.New("下载地址必须使用 HTTPS")
	}
	client := &http.Client{Timeout: 2 * time.Minute, CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if r.URL.Scheme != "https" {
			return errors.New("拒绝非 HTTPS 重定向")
		}
		if len(via) > 10 {
			return errors.New("重定向过多")
		}
		return nil
	}}
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "FC-Node-manager")
	response, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return nil, fmt.Errorf("下载 HTTP %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > max {
		return nil, errors.New("下载文件超过大小限制")
	}
	return data, nil
}
func resolve(ctx context.Context, version string) (release, error) {
	endpoint := "https://api.github.com/repos/fastcat920/FC-Node/releases/latest"
	if version != "" {
		if !releaseName.MatchString(version) {
			return release{}, errors.New("版本格式应为 vX.Y.Z")
		}
		endpoint = "https://api.github.com/repos/fastcat920/FC-Node/releases/tags/" + version
	}
	raw, err := get(ctx, endpoint, 1<<20)
	if err != nil {
		return release{}, err
	}
	var r release
	if err = json.Unmarshal(raw, &r); err != nil {
		return r, err
	}
	if !releaseName.MatchString(r.Tag) {
		return r, errors.New("无效发布版本")
	}
	return r, nil
}
func extractBinary(archive io.Reader, destination string) error {
	gz, err := gzip.NewReader(archive)
	if err != nil {
		return err
	}
	defer gz.Close()
	tr := tar.NewReader(io.LimitReader(gz, 512<<20))
	found := false
	for {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		// Read only the expected program; archive paths are never used for writes.
		if header.Typeflag != tar.TypeReg || filepath.Base(header.Name) != "fc-node" {
			continue
		}
		if found {
			return errors.New("安装包包含多个 fc-node")
		}
		found = true
		if header.Size <= 0 || header.Size > 256<<20 {
			return errors.New("程序大小无效")
		}
		f, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0755)
		if err != nil {
			return err
		}
		_, err = io.CopyN(f, tr, header.Size)
		syncErr := f.Sync()
		closeErr := f.Close()
		if err = errors.Join(err, syncErr, closeErr); err != nil {
			return err
		}
	}
	if !found {
		return errors.New("安装包中缺少 fc-node")
	}
	return nil
}
func download(ctx context.Context, dir string, r release) (string, error) {
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		return "", errors.New("支持 Linux amd64 和 arm64")
	}
	bundle := "fc-node-linux-" + runtime.GOARCH + ".tar.gz"
	base := repository + "/releases/download/" + r.Tag + "/"
	digest, err := get(ctx, base+bundle+".sha256", 4096)
	if err != nil {
		return "", err
	}
	fields := strings.Fields(string(digest))
	if len(fields) != 2 || strings.TrimPrefix(fields[1], "*") != bundle {
		return "", errors.New("无效 SHA-256 清单")
	}
	expected, err := hex.DecodeString(fields[0])
	if err != nil || len(expected) != sha256.Size {
		return "", errors.New("无效 SHA-256 摘要")
	}
	raw, err := get(ctx, base+bundle, 256<<20)
	if err != nil {
		return "", err
	}
	actual := sha256.Sum256(raw)
	if hex.EncodeToString(actual[:]) != strings.ToLower(fields[0]) {
		return "", errors.New("SHA-256 校验失败")
	}
	path := filepath.Join(dir, "fc-node")
	if err = extractBinary(bytes.NewReader(raw), path); err != nil {
		return "", err
	}
	got, err := output(ctx, path, "version")
	if err != nil {
		return "", err
	}
	if !strings.Contains(got, " "+r.Tag+" ") {
		return "", fmt.Errorf("程序版本不匹配: %s", got)
	}
	return path, nil
}
func copyFile(source, destination string) error {
	f, err := os.Open(source)
	if err != nil {
		return err
	}
	defer f.Close()
	tmp, err := os.CreateTemp(filepath.Dir(destination), ".fc-node-stage-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err = tmp.Chmod(0755); err == nil {
		_, err = io.Copy(tmp, f)
	}
	if err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), destination)
}
func waitHealthy(ctx context.Context, item Instance) error {
	// Require several active checks so immediate restart loops are detected.
	for i := 0; i < 4; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
		if item.state(ctx) != "active" {
			return errors.New("服务未保持 active，请查看日志")
		}
	}
	return nil
}

type preparedUpdate struct {
	release release
	binary  string
	cleanup func()
}

// Resolve and verify one package for the whole batch. Each instance still
// gets its own configuration check, backup and recovery.
func prepareUpdate(ctx context.Context, version string) (preparedUpdate, error) {
	r, err := resolve(ctx, version)
	if err != nil {
		return preparedUpdate{}, err
	}
	dir, err := os.MkdirTemp("", "fc-node-release-")
	if err != nil {
		return preparedUpdate{}, err
	}
	cleanup := func() { os.RemoveAll(dir) }
	binary, err := download(ctx, dir, r)
	if err != nil {
		cleanup()
		return preparedUpdate{}, err
	}
	return preparedUpdate{r, binary, cleanup}, nil
}

func (m *Manager) update(ctx context.Context, item Instance, update preparedUpdate) error {
	r, binary := update.release, update.binary
	fmt.Fprintf(m.Out, "当前 %s\n目标 %s 发布 %s 提交引用 %s\n", item.version(ctx), r.Tag, r.Published, r.Target)
	// A new binary must understand the old configuration before stopping the service.
	report, err := output(ctx, binary, "check", "-c", item.Config)
	if err != nil {
		return fmt.Errorf("候选版本检查失败: %s: %w", report, err)
	}
	if err = m.replace(ctx, item, binary, true); err != nil {
		return err
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	if executable == "/usr/local/bin/fc-node" {
		return copyFile(binary, executable)
	}
	return nil
}
func (m *Manager) replace(ctx context.Context, item Instance, binary string, backup bool) error {
	wasActive := item.state(ctx) == "active"
	previous := item.Binary + ".previous"
	if backup {
		if err := copyFile(item.Binary, previous); err != nil {
			return err
		}
	}
	// rollback also needs a recovery copy if activation fails.
	recovery := item.Binary + ".recovery"
	if err := copyFile(item.Binary, recovery); err != nil {
		return err
	}
	recovered := false
	defer func() {
		if recovered {
			os.Remove(recovery)
		}
	}()
	if err := service(ctx, "stop", item); err != nil {
		return err
	}
	installErr := copyFile(binary, item.Binary)
	if installErr == nil && wasActive {
		installErr = service(ctx, "start", item)
		if installErr == nil {
			installErr = waitHealthy(ctx, item)
		}
	}
	if installErr == nil {
		recovered = true
		return nil
	}
	// Recovery is independent of the request cancellation deadline.
	recoverCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	stopErr := service(recoverCtx, "stop", item)
	restoreErr := copyFile(recovery, item.Binary)
	if restoreErr == nil && wasActive {
		restoreErr = service(recoverCtx, "start", item)
	}
	if restoreErr == nil {
		recovered = true
	} else {
		restoreErr = fmt.Errorf("恢复失败，保留恢复程序 %s: %w", recovery, restoreErr)
	}
	return errors.Join(installErr, stopErr, restoreErr)
}
func (m *Manager) rollback(ctx context.Context, item Instance) error {
	previous := item.Binary + ".previous"
	if _, err := os.Stat(previous); err != nil {
		return fmt.Errorf("没有可回退版本: %w", err)
	}
	help, err := output(ctx, previous, "--help")
	if err != nil {
		return err
	}
	checker := previous
	if !strings.Contains(help, "check") {
		checker, err = os.Executable()
		if err != nil {
			return err
		}
		fmt.Fprintln(m.Out, "旧版没有 check 命令，使用当前管理器检查配置；启动失败会恢复当前程序")
	}
	report, err := output(ctx, checker, "check", "-c", item.Config)
	if err != nil {
		return fmt.Errorf("回退配置检查失败: %s: %w", report, err)
	}
	return m.replace(ctx, item, previous, false)
}
func (m *Manager) add(ctx context.Context) error {
	if err := requireRoot(); err != nil {
		return err
	}
	host, err := m.line("面板 HTTPS 地址: ")
	if err != nil {
		return err
	}
	parsed, err := url.Parse(host)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil {
		return errors.New("面板地址应为 HTTPS URL")
	}
	id, err := m.line("节点 ID: ")
	if err != nil {
		return err
	}
	if !nodeID.MatchString(id) {
		return errors.New("节点 ID 应为正整数")
	}
	existing, err := Discover("/etc/systemd/system")
	if err != nil {
		return err
	}
	for _, item := range existing {
		if strings.HasSuffix(item.Name, "-native-"+id) {
			return fmt.Errorf("节点 ID %s 已存在实例 %s，请使用更新功能；不同面板重复 ID 需要先分配不同实例目录", id, item.Name)
		}
	}
	// The official installer obtains the token from the terminal without echo.
	r, err := resolve(ctx, "")
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "fc-node-add-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	binary, err := download(ctx, dir, r)
	if err != nil {
		return err
	}
	_ = binary
	// Fetch the installer from the same immutable release tag.
	script, err := get(ctx, "https://raw.githubusercontent.com/fastcat920/FC-Node/"+r.Tag+"/deploy/native-install.sh", 1<<20)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, "native-install.sh")
	if err = os.WriteFile(path, script, 0600); err != nil {
		return err
	}
	p := exec.CommandContext(ctx, "bash", path, "--api-host", host, "--node-id", id)
	p.Stdin = os.Stdin
	p.Stdout = m.Out
	p.Stderr = m.Out
	return p.Run()
}

var nodeID = regexp.MustCompile(`^[1-9][0-9]*$`)
