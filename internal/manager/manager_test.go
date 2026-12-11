package manager

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func TestDiscoveryRetainsLegacyPaths(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"catnode", "fc-node"} {
		unit := "[Service]\nExecStart=/etc/" + name + "/native-100/fc-node server -c /etc/" + name + "/native-100/config.json\n"
		if err := os.WriteFile(filepath.Join(root, name+"-native-100.service"), []byte(unit), 0600); err != nil {
			t.Fatal(err)
		}
	}
	items, err := Discover(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 || items[0].Binary != "/etc/catnode/native-100/fc-node" || items[1].Name != "fc-node-native-100" {
		t.Fatalf("%+v", items)
	}
	if _, err := parseUnit("fc-node-native-100", "ExecStart=/bin/sh -c rm"); err == nil {
		t.Fatal("adopted an unrelated service")
	}
}

func TestArchiveOnlyExtractsProgram(t *testing.T) {
	var archive bytes.Buffer
	gz := gzip.NewWriter(&archive)
	tw := tar.NewWriter(gz)
	for _, name := range []string{"../../config.json", "fc-node-linux-amd64/fc-node"} {
		data := []byte("program")
		tw.WriteHeader(&tar.Header{Name: name, Mode: 0755, Size: int64(len(data)), Typeflag: tar.TypeReg})
		tw.Write(data)
	}
	tw.Close()
	gz.Close()
	dir := t.TempDir()
	path := filepath.Join(dir, "binary")
	if err := extractBinary(bytes.NewReader(archive.Bytes()), path); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "program" {
		t.Fatalf("%s %v", got, err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatal("unexpected archive output")
	}
}

func TestFailedReplacementRestoresProgram(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires shell")
	}
	dir := t.TempDir()
	systemctl := filepath.Join(dir, "systemctl")
	// start fails for the new program and succeeds after recovery.
	binary := filepath.Join(dir, "fc-node")
	script := "#!/bin/sh\ncase \"$1\" in\nis-active) echo active;;\nstart) test \"$(cat '" + binary + "')\" = old;;\nesac\n"
	if err := os.WriteFile(systemctl, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	os.WriteFile(binary, []byte("old"), 0755)
	next := filepath.Join(dir, "next")
	os.WriteFile(next, []byte("new"), 0755)
	m := &Manager{Out: io.Discard}
	item := Instance{Name: "fc-node-native-100", Binary: binary, Directory: dir}
	if err := m.replace(context.Background(), item, next, true); err == nil {
		t.Fatal("failed activation reported success")
	}
	for _, name := range []string{binary, binary + ".previous"} {
		data, err := os.ReadFile(name)
		if err != nil || string(data) != "old" {
			t.Fatalf("lost recovery program %s: %v", data, err)
		}
	}
}

func TestNonInteractiveInvocationShowsHelp(t *testing.T) {
	old := os.Stdin
	f, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	os.Stdin = f
	defer func() { os.Stdin = old }()
	var out bytes.Buffer
	root := &cobra.Command{Use: "fc-node"}
	root.SetOut(&out)
	(&Manager{Out: &out}).Register(root, "test")
	root.SetArgs(nil)
	if err = root.Execute(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "update") {
		t.Fatal("missing help")
	}
}
