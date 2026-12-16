// Package nodestats shares aggregate counters with the local systemd manager.
package nodestats

import (
	"encoding/json"
	"fmt"
	"github.com/fastcat920/fcnv3"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

func Path(pid, id int) string {
	if runtime.GOOS != "linux" || pid <= 0 || id <= 0 {
		return ""
	}
	return fmt.Sprintf("/run/fc-node-%d-%d.json", pid, id)
}

func Write(path string, stats fcnv3.ConnectionStats) error {
	data, err := json.Marshal(stats)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".fc-node-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), path)
}

func Read(path string) string {
	info, err := os.Stat(path)
	if err != nil || time.Since(info.ModTime()) > 15*time.Second {
		return ""
	}
	data, err := os.ReadFile(path)
	var st fcnv3.ConnectionStats
	if err != nil || json.Unmarshal(data, &st) != nil || st.MaxStreams <= 0 || st.MaxUDPStreams <= 0 || st.MaxConnections <= 0 {
		return ""
	}
	return Format(st)
}

func Level(st fcnv3.ConnectionStats) string {
	used := max(float64(st.Streams)/float64(st.MaxStreams), float64(st.Active)/float64(st.MaxConnections), float64(st.UDPStreams)/float64(st.MaxUDPStreams))
	if used > 0.9 {
		return "容量紧张"
	}
	if used >= 0.7 {
		return "繁忙"
	}
	return "正常"
}

func Format(st fcnv3.ConnectionStats) string {
	return fmt.Sprintf("  FCN v3  %s  QUIC %d/%d  TCP %d  UDP %d/%d\n  总并发流 %d/%d (%.1f%%)  峰值 %d  等待 %d/%d  累计接收/释放 %d/%d\n  连接拒绝 %d  排队已满 %d  等待超时 %d  认证失败 %d  上游建立超时 %d  UDP 超限丢包 %d",
		Level(st), st.Active, st.MaxConnections, st.Streams-st.UDPStreams, st.UDPStreams, st.MaxUDPStreams,
		st.Streams, st.MaxStreams, 100*float64(st.Streams)/float64(st.MaxStreams), st.PeakStreams, st.Waiting, st.MaxPendingStreams, st.Admitted, st.Returned,
		st.GlobalRejected+st.SourceRejected, st.QueueFull, st.QueueExpired, st.AuthFailed, st.SetupTimeouts, st.Oversize)
}
