package core

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"github.com/fastcat920/fcnv3"
	log "github.com/sirupsen/logrus"
	"io"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
)

type stageMetrics struct{ attempts, failed, timeouts atomic.Uint64 }
type outboundMetrics struct{ dns, tcp, udp, reply stageMetrics }

func (m *stageMetrics) record(failed bool, err, setup error) {
	m.attempts.Add(1)
	if !failed {
		return
	}
	m.failed.Add(1)
	var ne net.Error
	if errors.Is(setup, context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &ne) && ne.Timeout() {
		m.timeouts.Add(1)
	}
}

// Xray dispatch returns a pipe. Count only the first non-empty read or
// terminal error, without setting a new deadline on the application stream.
func (c *fcnV3DispatchConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if !c.udp && c.metrics != nil && (n > 0 || err != nil) {
		c.first.Do(func() { c.metrics.reply.record(n == 0, err, nil) })
	}
	return n, err
}

func socketDrops(r io.Reader, inode string) (uint64, bool) {
	scan := bufio.NewScanner(r)
	for scan.Scan() {
		f := strings.Fields(scan.Text())
		if len(f) >= 13 && f[9] == inode {
			drops, e := strconv.ParseUint(f[len(f)-1], 10, 64)
			return drops, e == nil
		}
	}
	return 0, false
}

func udpDrops(conn net.PacketConn) (uint64, bool) {
	udp, ok := conn.(*net.UDPConn)
	if runtime.GOOS != "linux" || !ok {
		return 0, false
	}
	raw, e := udp.SyscallConn()
	if e != nil {
		return 0, false
	}
	var link string
	if raw.Control(func(fd uintptr) { link, _ = os.Readlink(fmt.Sprintf("/proc/self/fd/%d", fd)) }) != nil {
		return 0, false
	}
	id, ok := strings.CutPrefix(link, "socket:[")
	if !ok {
		return 0, false
	}
	id, ok = strings.CutSuffix(id, "]")
	if !ok || id == "" {
		return 0, false
	}
	for _, path := range []string{"/proc/net/udp", "/proc/net/udp6"} {
		file, e := os.Open(path)
		if e != nil {
			continue
		}
		drops, found := socketDrops(file, id)
		file.Close()
		if found {
			return drops, true
		}
	}
	return 0, false
}

func (n *fcnV3Node) reportQuality(id int, s fcnv3.ConnectionStats, q fcnv3.Quality, peak int) {
	f := log.Fields{"node_id": id, "live": q.Live, "live_sent": q.Sent, "live_lost": q.Lost, "rx_stalled_peak": peak,
		"global_denied": s.GlobalDenied, "conn_denied": s.ConnectionDenied, "udp_global_denied": s.UDPGlobalDenied, "udp_conn_denied": s.UDPConnectionDenied}
	if q.RTTSamples > 0 {
		f["avg_rtt_us"] = q.RTTTotal.Microseconds() / int64(q.RTTSamples)
		f["max_rtt_us"] = q.RTTMax.Microseconds()
	}
	if q.Sent > 0 {
		f["live_loss_ppm"] = float64(q.Lost) * 1e6 / float64(q.Sent)
	}
	drops, ok := udpDrops(n.socket)
	f["udp_drops_available"] = ok
	if ok {
		f["udp_socket_drops"] = drops
	}
	for key, m := range map[string]*stageMetrics{"dns": &n.metrics.dns, "tcp_dispatch": &n.metrics.tcp, "udp_dispatch": &n.metrics.udp, "tcp_first_read": &n.metrics.reply} {
		f[key+"_total"] = m.attempts.Load()
		f[key+"_failed"] = m.failed.Load()
		f[key+"_timeouts"] = m.timeouts.Load()
	}
	log.WithFields(f).Info("FCN v3 path quality")
}
