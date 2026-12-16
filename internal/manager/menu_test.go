package manager

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

func TestMenuSelection(t *testing.T) {
	items := []Instance{{Name: "catnode-native-8"}, {Name: "fc-node-native-12"}, {Name: "fc-node-native-13"}, {Name: "fc-node-native-21"}, {Name: "fc-node-native-33"}}
	for _, tc := range []struct {
		input string
		multi bool
		want  string
	}{
		{"1", false, "1"}, {"catnode-native-8.service", false, "1"}, {"fc-node-native-21", true, "4"},
		{"", true, "12345"}, {"  ", true, "12345"}, {"all", true, "12345"}, {"1,3,5", true, "135"}, {"1-5", true, "12345"}, {"1,3-5", true, "1345"}, {"3， 1 - 4,3", true, "3124"},
	} {
		got, err := menuSelection(items, tc.input, tc.multi)
		if err != nil || len(got) != len(tc.want) {
			t.Fatalf("%q: %v %v", tc.input, got, err)
		}
		for i, item := range got {
			if item != items[tc.want[i]-'1'] {
				t.Fatalf("%q: incorrect order %v", tc.input, got)
			}
		}
	}
	for _, input := range []string{"0", "1,6", "2-1", "1-", "-1", "1,,2", "all,1", "1-100000000000000000000", "1-2-3", "fc-node-native-99"} {
		if got, err := menuSelection(items, input, true); err == nil || got != nil {
			t.Errorf("accepted partial selection %q: %v", input, got)
		}
	}
	for _, input := range []string{"", "all", "1-2", "1,3", "1，1"} {
		if _, err := menuSelection(items, input, false); err == nil {
			t.Errorf("allowed batch %q in single mode", input)
		}
	}
}

func TestMenuBatchSummary(t *testing.T) {
	var out bytes.Buffer
	m := Manager{Out: &out}
	items := []Instance{{Name: "one"}, {Name: "two"}, {Name: "three"}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var order []string
	m.runBatch(ctx, "检查配置", items, func(item Instance) error {
		order = append(order, item.Name)
		if item.Name == "two" {
			return errors.New("bad config")
		}
		return nil
	})
	if strings.Join(order, ",") != "one,two,three" || strings.Count(out.String(), "──────\n") != 2 || !strings.Contains(out.String(), "成功 2，失败 1，未执行 0") || !strings.Contains(out.String(), "失败实例： two") {
		t.Fatal(out.String())
	}
	out.Reset()
	m.runBatch(ctx, "启动节点", items, func(item Instance) error { cancel(); return nil })
	if !strings.Contains(out.String(), "未执行 2") {
		t.Fatal(out.String())
	}
}
