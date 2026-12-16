package manager

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/fastcat920/FC-Node/internal/nodestats"
	"github.com/mattn/go-isatty"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

type Instance struct {
	Name      string
	Directory string
	Binary    string
	Config    string
}

var instanceName = regexp.MustCompile(`^(fc-node|catnode)-native-[1-9][0-9]*$`)
var releaseName = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+$`)

func Discover(roots ...string) ([]Instance, error) {
	var result []Instance
	for _, root := range roots {
		entries, err := os.ReadDir(root)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			name := strings.TrimSuffix(entry.Name(), ".service")
			if !instanceName.MatchString(name) || !strings.HasSuffix(entry.Name(), ".service") {
				continue
			}
			data, err := os.ReadFile(filepath.Join(root, entry.Name()))
			if err != nil {
				return nil, err
			}
			item, err := parseUnit(name, string(data))
			if err != nil {
				return nil, err
			}
			result = append(result, item)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}
func parseUnit(name, data string) (Instance, error) {
	var item Instance
	item.Name = name
	// Only adopt the exact layout produced by our installers.
	id := name[strings.LastIndex(name, "-")+1:]
	for _, prefix := range []string{"fc-node", "catnode"} {
		dir := "/etc/" + prefix + "/native-" + id
		for _, binary := range []string{"fc-node", "catnode"} {
			expected := "ExecStart=" + dir + "/" + binary + " server -c " + dir + "/config.json"
			for _, line := range strings.Split(data, "\n") {
				if strings.TrimSpace(line) == expected {
					item.Directory = dir
					item.Binary = filepath.Join(dir, binary)
					item.Config = filepath.Join(dir, "config.json")
					return item, nil
				}
			}
		}
	}
	return item, fmt.Errorf("%s has an unsupported ExecStart; inspect its unit before managing it", name)
}
func panelLabel(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "配置不可读"
	}
	var c struct {
		Nodes []struct {
			APIHost string `json:"ApiHost"`
			NodeID  int    `json:"NodeID"`
		}
	}
	if json.Unmarshal(raw, &c) != nil {
		return "配置无效"
	}
	var labels []string
	for _, n := range c.Nodes {
		u, err := url.Parse(n.APIHost)
		if err == nil {
			labels = append(labels, fmt.Sprintf("%s/%d", u.Hostname(), n.NodeID))
		}
	}
	return strings.Join(labels, ", ")
}
func output(ctx context.Context, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	raw, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(raw)), err
}
func service(ctx context.Context, action string, item Instance) error {
	result, err := output(ctx, "systemctl", action, item.Name+".service")
	if err != nil {
		return fmt.Errorf("%s %s: %s: %w", action, item.Name, result, err)
	}
	return nil
}
func (i Instance) state(ctx context.Context) string {
	result, _ := output(ctx, "systemctl", "is-active", i.Name+".service")
	return result
}
func (i Instance) version(ctx context.Context) string {
	result, err := output(ctx, i.Binary, "version")
	if err != nil {
		return "无法查询版本"
	}
	return result
}

type Manager struct {
	Input *bufio.Reader
	Out   io.Writer
}

func New() *Manager { return &Manager{Input: bufio.NewReader(os.Stdin), Out: os.Stdout} }
func (m *Manager) line(prompt string) (string, error) {
	fmt.Fprint(m.Out, prompt)
	text, err := m.Input.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(text), nil
}
func requireLinux() error {
	if runtime.GOOS != "linux" {
		return errors.New("节点管理需要 Linux systemd")
	}
	return nil
}
func requireRoot() error {
	if err := requireLinux(); err != nil {
		return err
	}
	if os.Geteuid() != 0 {
		return errors.New("请用 sudo 或 root 执行")
	}
	return nil
}
func (m *Manager) selectInstances(name string, all bool) ([]Instance, error) {
	if name != "" && all {
		return nil, errors.New("--instance 与 --all 只能选择一个")
	}
	items, err := Discover("/etc/systemd/system")
	if err != nil {
		return nil, err
	}
	if all {
		if len(items) == 0 {
			return nil, errors.New("没有已安装节点")
		}
		return items, nil
	}
	for _, item := range items {
		if item.Name == strings.TrimSuffix(name, ".service") {
			return []Instance{item}, nil
		}
	}
	return nil, fmt.Errorf("未找到实例 %q，请先运行 fc-node status", name)
}
func (m *Manager) status(ctx context.Context) error {
	if err := requireLinux(); err != nil {
		return err
	}
	items, err := Discover("/etc/systemd/system")
	if err != nil {
		return err
	}
	if len(items) == 0 {
		fmt.Fprintln(m.Out, "没有已安装节点")
		return nil
	}
	for i, item := range items {
		m.separator(i)
		state := item.state(ctx)
		fmt.Fprintf(m.Out, "%s  %s  %s\n  %s\n", item.Name, state, panelLabel(item.Config), item.version(ctx))
		if state == "active" {
			raw, err := output(ctx, "systemctl", "show", item.Name+".service", "-p", "MainPID", "--value")
			pid, _ := strconv.Atoi(raw)
			id, _ := strconv.Atoi(item.Name[strings.LastIndexByte(item.Name, '-')+1:])
			if err == nil {
				if path := nodestats.Path(pid, id); path != "" {
					if raw, e := os.ReadFile(path + ".geo"); e == nil {
						var databases map[string]int64
						if json.Unmarshal(raw, &databases) == nil {
							for _, kind := range []string{"geosite", "geoip"} {
								if ts := databases[kind]; ts > 0 {
									fmt.Fprintf(m.Out, "  %s 可用  数据文件时间 %s\n", kind, time.Unix(ts, 0).Format("2006-01-02 15:04:05"))
								}
							}
						}
					}
				}
				if details := nodestats.Read(nodestats.Path(pid, id)); details != "" {
					fmt.Fprintln(m.Out, details)
				}
			}
		}
	}
	return nil
}
func (m *Manager) confirm(item Instance, purge bool) error {
	fmt.Fprintf(m.Out, "将停止并卸载 %s\n程序 %s\n配置 %s\n", item.Name, item.Binary, item.Config)
	if purge {
		fmt.Fprintln(m.Out, "将删除该实例整个目录，包括证书和未上报流量", item.Directory)
	} else {
		fmt.Fprintln(m.Out, "保留配置、证书和流量数据")
	}
	answer, err := m.line("输入实例完整名称确认: ")
	if err != nil {
		return err
	}
	if answer != item.Name {
		return errors.New("已取消卸载")
	}
	return nil
}
func (m *Manager) uninstall(ctx context.Context, item Instance, purge bool) error {
	if err := m.confirm(item, purge); err != nil {
		return err
	}
	if err := service(ctx, "stop", item); err != nil {
		return err
	}
	// disable may report already-disabled units, so check its actual result.
	if err := service(ctx, "disable", item); err != nil {
		return err
	}
	if err := os.Remove("/etc/systemd/system/" + item.Name + ".service"); err != nil {
		return err
	}
	if _, err := output(ctx, "systemctl", "daemon-reload"); err != nil {
		return err
	}
	if purge {
		return os.RemoveAll(item.Directory)
	}
	return os.Remove(item.Binary)
}
func (m *Manager) Register(root *cobra.Command, version string) {
	root.RunE = func(c *cobra.Command, args []string) error {
		if len(args) > 0 {
			return errors.New("未知命令")
		}
		if !isatty.IsTerminal(os.Stdin.Fd()) {
			return c.Help()
		}
		return m.menu(c.Context(), version)
	}
	root.AddCommand(&cobra.Command{Use: "menu", Short: "打开管理菜单", Args: cobra.NoArgs, RunE: func(c *cobra.Command, _ []string) error { return m.menu(c.Context(), version) }})
	for _, action := range []string{"status", "start", "stop", "restart", "logs", "update", "rollback", "uninstall"} {
		action := action
		var instance, versionFlag string
		var all, follow, purge bool
		cmd := &cobra.Command{Use: action, Args: cobra.NoArgs, Short: "节点管理 " + action, RunE: func(c *cobra.Command, _ []string) error {
			if err := requireLinux(); err != nil {
				return err
			}
			if action == "status" {
				return m.status(c.Context())
			}
			items, err := m.selectInstances(instance, all)
			if err != nil {
				return err
			}
			if action == "logs" {
				if len(items) != 1 {
					return errors.New("请选择一个日志实例")
				}
				args := []string{"-u", items[0].Name + ".service", "-n", "100", "--no-pager"}
				if follow {
					args = append(args, "-f")
				}
				p := exec.CommandContext(c.Context(), "journalctl", args...)
				p.Stdout = m.Out
				p.Stderr = m.Out
				return p.Run()
			}
			unlock, err := lock()
			if err != nil {
				return err
			}
			defer unlock()
			var update preparedUpdate
			if action == "update" {
				update, err = prepareUpdate(c.Context(), versionFlag)
				if err != nil {
					return err
				}
				defer update.cleanup()
			}
			for _, item := range items {
				switch action {
				case "update":
					err = m.update(c.Context(), item, update)
				case "rollback":
					err = m.rollback(c.Context(), item)
				case "uninstall":
					err = m.uninstall(c.Context(), item, purge)
				default:
					err = service(c.Context(), action, item)
				}
				if err != nil {
					return err
				}
				fmt.Fprintln(m.Out, item.Name, action, "完成")
			}
			return nil
		}}
		if action != "status" {
			cmd.Flags().StringVar(&instance, "instance", "", "服务实例名")
			cmd.Flags().BoolVar(&all, "all", false, "操作全部实例")
		}
		if action == "update" {
			cmd.Flags().StringVar(&versionFlag, "version", "", "指定 Release，留空获取最新正式版")
		}
		if action == "logs" {
			cmd.Flags().BoolVar(&follow, "follow", false, "持续查看日志")
		}
		if action == "uninstall" {
			cmd.Flags().BoolVar(&purge, "purge", false, "删除实例配置和数据")
		}
		root.AddCommand(cmd)
	}
}
func (m *Manager) Versions(ctx context.Context) error {
	if err := requireLinux(); err != nil {
		return err
	}
	items, err := Discover("/etc/systemd/system")
	if err != nil {
		return err
	}
	for i, item := range items {
		m.separator(i)
		fmt.Fprintf(m.Out, "%s\n安装程序 %s\n配置 %s\n%s\n", item.Name, item.Binary, item.Config, item.version(ctx))
		pid, err := output(ctx, "systemctl", "show", item.Name+".service", "-p", "MainPID", "--value")
		if err == nil && regexp.MustCompile(`^[1-9][0-9]*$`).MatchString(pid) {
			running, err := output(ctx, "/proc/"+pid+"/exe", "version")
			if err != nil {
				fmt.Fprintln(m.Out, "运行进程版本查询失败", err)
			} else {
				fmt.Fprintln(m.Out, "运行进程 PID", pid, running)
			}
		} else {
			fmt.Fprintln(m.Out, "没有运行进程")
		}
	}
	return nil
}
