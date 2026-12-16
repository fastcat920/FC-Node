package manager

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
)

func (m *Manager) separator(index int) {
	if index > 0 {
		fmt.Fprintln(m.Out, "\n────────────────────────────────────────")
	}
}

// Interpret indices against the exact list shown to the operator.
func menuSelection(items []Instance, input string, multi bool) ([]Instance, error) {
	input = strings.TrimSpace(input)
	if len(items) == 0 {
		return nil, errors.New("没有已安装节点")
	}
	if multi && (input == "" || strings.EqualFold(input, "all")) {
		return items, nil
	}
	for _, item := range items {
		if item.Name == strings.TrimSuffix(input, ".service") {
			return []Instance{item}, nil
		}
	}
	input = strings.ReplaceAll(input, "，", ",")
	if !multi && (strings.ContainsAny(input, ",-") || strings.EqualFold(input, "all")) {
		return nil, errors.New("此操作仅支持单个实例")
	}
	index := func(v string) (int, error) {
		n, err := strconv.ParseUint(strings.TrimSpace(v), 10, 31)
		if err != nil || n < 1 || int(n) > len(items) {
			return 0, fmt.Errorf("无效序号 %q，请输入 1 至 %d", v, len(items))
		}
		return int(n) - 1, nil
	}
	seen := make([]bool, len(items))
	var selected []Instance
	for _, part := range strings.Split(input, ",") {
		left, right, hasRange := strings.Cut(part, "-")
		start, err := index(left)
		if err != nil {
			return nil, err
		}
		end := start
		if hasRange {
			end, err = index(right)
			if err != nil {
				return nil, err
			}
			if end < start {
				return nil, fmt.Errorf("范围 %q 请从小到大填写", part)
			}
		}
		for i := start; i <= end; i++ {
			if !seen[i] {
				selected = append(selected, items[i])
				seen[i] = true
			}
		}
	}
	return selected, nil
}

var menuChoices = []struct{ action, label string }{
	{"exit", "退出"}, {"status", "查看节点状态"}, {"add", "添加节点"},
	{"start", "启动节点"}, {"stop", "停止节点"}, {"restart", "重启节点"},
	{"logs", "查看日志"}, {"update", "更新节点"}, {"rollback", "回退版本"},
	{"check", "检查配置"}, {"version", "查看版本详情"}, {"uninstall", "卸载节点"},
}

func (m *Manager) menu(ctx context.Context, version string) error {
	if err := requireLinux(); err != nil {
		return err
	}
	for ctx.Err() == nil {
		fmt.Fprintf(m.Out, "\nFC-Node 管理 %s\n", version)
		for i := 1; i < len(menuChoices); i++ {
			fmt.Fprintf(m.Out, "%2d %s\n", i, menuChoices[i].label)
		}
		answer, err := m.line(" 0 退出\n请选择: ")
		if err != nil {
			return err
		}
		n, err := strconv.Atoi(answer)
		if err != nil || n < 0 || n >= len(menuChoices) {
			fmt.Fprintln(m.Out, "无效选项")
			continue
		}
		choice := menuChoices[n]
		switch choice.action {
		case "exit":
			return nil
		case "version":
			err = m.Versions(ctx)
		case "status":
			err = m.status(ctx)
		case "add":
			err = m.add(ctx)
		default:
			err = m.chooseInstances(ctx, choice.action, choice.label)
		}
		if err != nil {
			fmt.Fprintln(m.Out, err)
		}
	}
	return ctx.Err()
}

func (m *Manager) chooseInstances(ctx context.Context, action, label string) error {
	items, err := Discover("/etc/systemd/system")
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return errors.New("没有已安装节点")
	}
	fmt.Fprintln(m.Out, label)
	for i, item := range items {
		version := "版本未知"
		fields := strings.Fields(strings.SplitN(item.version(ctx), "\n", 2)[0])
		if len(fields) >= 2 {
			version = fields[1]
		}
		fmt.Fprintf(m.Out, "%d. %s %s  [%s]\n", i+1, item.Name, panelLabel(item.Config), version)
	}
	multi := action != "logs" && action != "uninstall"
	prompt := "输入单个实例序号或完整名称（回车返回）: "
	if multi {
		prompt = "输入序号、范围或实例完整名称（如 1,3-5，回车选择全部节点，0 返回）: "
	}
	answer, err := m.line(prompt)
	if err != nil || (!multi && answer == "") || (multi && answer == "0") {
		return err
	}
	selected, err := menuSelection(items, answer, multi)
	if err != nil {
		return err
	}
	var update preparedUpdate
	if action != "logs" && action != "check" {
		unlock, err := lock()
		if err != nil {
			return err
		}
		defer unlock()
		if action == "update" {
			v, err := m.line("目标版本（回车为最新正式版）: ")
			if err != nil {
				return err
			}
			update, err = prepareUpdate(ctx, v)
			if err != nil {
				return err
			}
			defer update.cleanup()
		}
	}
	m.runBatch(ctx, label, selected, func(item Instance) error {
		var cmd *exec.Cmd
		switch action {
		case "logs":
			cmd = exec.CommandContext(ctx, "journalctl", "-u", item.Name+".service", "-n", "100", "--no-pager")
		case "check":
			cmd = exec.CommandContext(ctx, item.Binary, "check", "-c", item.Config)
		case "start", "stop", "restart":
			return service(ctx, action, item)
		case "update":
			return m.update(ctx, item, update)
		case "rollback":
			return m.rollback(ctx, item)
		case "uninstall":
			return m.uninstall(ctx, item, false)
		default:
			return errors.New("无效操作")
		}
		cmd.Stdout, cmd.Stderr = m.Out, m.Out
		return cmd.Run()
	})
	return nil
}

func (m *Manager) runBatch(ctx context.Context, label string, items []Instance, run func(Instance) error) {
	var failed []string
	done := 0
	for i, item := range items {
		if ctx.Err() != nil {
			break
		}
		m.separator(i)
		fmt.Fprintf(m.Out, "[%d/%d] %s · %s\n", i+1, len(items), label, item.Name)
		if err := run(item); err != nil {
			failed = append(failed, item.Name)
			fmt.Fprintln(m.Out, "操作失败", err)
		} else {
			fmt.Fprintln(m.Out, "操作完成")
		}
		done++
	}
	if len(items) > 1 {
		fmt.Fprintf(m.Out, "\n%s汇总：成功 %d，失败 %d，未执行 %d\n", label, done-len(failed), len(failed), len(items)-done)
		if len(failed) > 0 {
			fmt.Fprintln(m.Out, "失败实例：", strings.Join(failed, "、"))
		}
	}
}
