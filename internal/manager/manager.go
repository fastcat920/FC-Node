package manager

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	for _, item := range items {
		fmt.Fprintf(m.Out, "%s  %s  %s\n  %s\n", item.Name, item.state(ctx), panelLabel(item.Config), item.version(ctx))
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
			if action == "update" {
				release, err := resolve(c.Context(), versionFlag)
				if err != nil {
					return err
				}
				versionFlag = release.Tag
			}
			for _, item := range items {
				switch action {
				case "update":
					err = m.update(c.Context(), item, versionFlag)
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
func (m *Manager) menu(ctx context.Context, version string) error {
	if err := requireLinux(); err != nil {
		return err
	}
	for {
		fmt.Fprintf(m.Out, "\nFC-Node 管理 %s\n1 查看节点状态\n2 添加节点\n3 启动 / 停止 / 重启\n4 查看日志\n5 更新\n6 回退版本\n7 检查配置\n8 查看版本详情\n9 卸载节点\n0 退出\n", version)
		choice, err := m.line("请选择: ")
		if err != nil {
			return err
		}
		if choice == "0" {
			return nil
		}
		if choice == "8" {
			if err := m.Versions(ctx); err != nil {
				fmt.Fprintln(m.Out, err)
			}
			continue
		}
		if choice == "1" {
			if err := m.status(ctx); err != nil {
				fmt.Fprintln(m.Out, err)
			}
			continue
		}
		if choice == "2" {
			if err := m.add(ctx); err != nil {
				fmt.Fprintln(m.Out, err)
			}
			continue
		}
		items, err := Discover("/etc/systemd/system")
		if err != nil {
			return err
		}
		for i, item := range items {
			currentVersion := "版本未知"
			firstLine := strings.SplitN(item.version(ctx), "\n", 2)[0]
			fields := strings.Fields(firstLine)
			if len(fields) >= 2 {
				currentVersion = fields[1]
			}
			fmt.Fprintf(m.Out, "%d. %s %s  [%s]\n", i+1, item.Name, panelLabel(item.Config), currentVersion)
		}
		answer, err := m.line("输入实例序号或完整名称（回车返回）: ")
		if err != nil {
			return err
		}
		if answer == "" {
			continue
		}
		if index, e := strconv.Atoi(answer); e == nil && index > 0 && index <= len(items) {
			answer = items[index-1].Name
		}
		selected, err := m.selectInstances(answer, false)
		if err != nil {
			fmt.Fprintln(m.Out, err)
			continue
		}
		item := selected[0]
		if choice == "4" {
			p := exec.CommandContext(ctx, "journalctl", "-u", item.Name+".service", "-n", "100", "--no-pager")
			p.Stdout = m.Out
			p.Stderr = m.Out
			err = p.Run()
		} else if choice == "7" {
			p := exec.CommandContext(ctx, item.Binary, "check", "-c", item.Config)
			p.Stdout = m.Out
			p.Stderr = m.Out
			err = p.Run()
		} else {
			unlock, e := lock()
			if e != nil {
				fmt.Fprintln(m.Out, e)
				continue
			}
			switch choice {
			case "3":
				action, e := m.line("输入 start / stop / restart: ")
				if e != nil {
					err = e
				} else if action == "start" || action == "stop" || action == "restart" {
					err = service(ctx, action, item)
				} else {
					err = errors.New("无效操作")
				}
			case "5":
				v, e := m.line("目标版本（回车为最新正式版）: ")
				if e != nil {
					err = e
				} else {
					err = m.update(ctx, item, v)
				}
			case "6":
				err = m.rollback(ctx, item)
			case "9":
				err = m.uninstall(ctx, item, false)
			default:
				err = errors.New("无效选项")
			}
			unlock()
		}
		if err != nil {
			fmt.Fprintln(m.Out, "操作失败", err)
		} else {
			fmt.Fprintln(m.Out, "操作完成")
		}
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
	for _, item := range items {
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
