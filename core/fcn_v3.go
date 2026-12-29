package core

import (
	"context"
	"errors"
	"fmt"
	"github.com/fastcat920/FC-Node/internal/nodestats"
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"time"

	panel "github.com/fastcat920/FC-Node/api/v2board"
	"github.com/fastcat920/FC-Node/common/format"
	"github.com/fastcat920/FC-Node/core/app/dispatcher"
	"github.com/fastcat920/fcn"
	"github.com/fastcat920/fcnv3"
	"github.com/metacubex/tls"
	log "github.com/sirupsen/logrus"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	xn "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	xcore "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/dns"
)

type fcnV3Account struct {
	credential fcnv3.Credential
	uid        int
}

type fcnV3Node struct {
	metrics  outboundMetrics
	protocol string
	tag      string
	server   *fcnv3.Server
	socket   net.PacketConn
	done     chan struct{}
	stopOnce sync.Once
	dns      dns.Client
	dnsSlots chan struct{}
	mu       sync.Mutex
	accounts map[string]fcnV3Account
}

func (v *V2Core) fcnV3Node(tag string) *fcnV3Node {
	v.fcnMu.Lock()
	defer v.fcnMu.Unlock()
	return v.fcnV3Nodes[tag]
}

func fcnV3Certificate(ci *panel.CertInfo) (*tls.Config, error) {
	if ci == nil || ci.CertFile == "" || ci.KeyFile == "" {
		return nil, errors.New("FCN v3 requires certificate and key files")
	}
	switch ci.CertMode {
	case "file", "dns", "http":
	default:
		return nil, errors.New("FCN v3 requires file, DNS or HTTP certificate mode")
	}
	cfg, err := fcnFileCertificateConfig(ci.CertFile, ci.KeyFile, ci.CertDomain, ci.RejectUnknownSni)
	if err != nil {
		return nil, fmt.Errorf("FCN v3 certificate: %w", err)
	}
	return cfg, nil
}

func (v *V2Core) addFCNV3(tag string, info *panel.NodeInfo, limits fcnv3.ConnectionLimits) error {
	if info.Type == "fcn-v4" {
		if limits.V32Experiment != "" || limits.EnableV31 {
			return errors.New("FCN v4 cannot override the selected profile with experimental options")
		}
		if !fcnv3.SupportsV4() {
			return errors.New("FCN v4 requires a queue-enabled node")
		}
		limits.V32Experiment = fcnv3.ExperimentL
	}
	if info.Security != panel.Tls || info.Common == nil {
		return errors.New("FCN v3 requires TLS")
	}
	tlsConfig, err := fcnV3Certificate(info.Common.CertInfo)
	if err != nil {
		return err
	}
	dnsClient, ok := v.Server.GetFeature(dns.ClientType()).(dns.Client)
	if !ok {
		return errors.New("FCN v3 requires the Xray DNS feature")
	}
	n := &fcnV3Node{protocol: info.Type, tag: tag, done: make(chan struct{}), dns: dnsClient, dnsSlots: make(chan struct{}, 32)}
	n.server, err = fcnv3.NewServer(fcnv3.ServerConfig{
		V32Experiment: limits.V32Experiment, LongRTTController: fcn.LongRTTBBR(fcnv3.UsesFastUDP(limits.V32Experiment)),
		EnableV31:        limits.EnableV31,
		ConnectionLimits: limits,
		OnConnectionRejected: func(reason string, used int, stats fcnv3.ConnectionStats) {
			log.WithFields(log.Fields{"node_id": info.Id, "reason": reason, "used": used, "active": stats.Active, "max": stats.MaxConnections, "max_per_ip": stats.MaxConnectionsPerIP}).Warn("FCN v3 QUIC connection rejected")
		},
		TLSConfig: tlsConfig, EnableUDP: true, MeterV3: fcn.NewQUICBBR, V31Controller: fcn.NewQUICBBR,
		OnConnectRejected: func(network, reason string) {
			log.WithFields(log.Fields{"tag": tag, "network": network, "reason": reason}).
				Warn("FCN v3 CONNECT rejected")
		},
		Dispatch: func(setup, lifetime context.Context, request fcnv3.DispatchRequest) (net.Conn, error) {
			return n.dispatch(v.Server, setup, lifetime, request)
		},
	})
	if err != nil {
		return err
	}
	n.socket, err = net.ListenPacket("udp", net.JoinHostPort(info.Common.ListenIP, strconv.Itoa(info.Common.ServerPort)))
	if err != nil {
		_ = n.server.Close()
		return err
	}
	v.fcnMu.Lock()
	if v.fcnV3Nodes[tag] != nil {
		v.fcnMu.Unlock()
		n.stop()
		return errors.New("FCN v3 node already exists")
	}
	if v.fcnV3Nodes == nil {
		v.fcnV3Nodes = make(map[string]*fcnV3Node)
	}
	v.fcnV3Nodes[tag] = n
	v.fcnMu.Unlock()
	go n.reportCapacity(info.Id)
	go func() {
		defer close(n.done)
		defer n.stop()
		if err := n.server.Serve(n.socket); err != nil && !errors.Is(err, net.ErrClosed) && !errors.Is(err, context.Canceled) {
			log.WithField("tag", tag).WithError(err).Error("FCN v3 listener failed")
		}
	}()
	return nil
}

func (n *fcnV3Node) reportCapacity(nodeID int) {
	path := nodestats.Path(os.Getpid(), nodeID)
	if path != "" {
		defer os.Remove(path)
	}
	ticker := time.NewTicker(5 * time.Second)
	var logged, lastQuality time.Time
	var peak int
	var level string
	var writeFailed bool
	defer ticker.Stop()
	var previous fcnv3.ConnectionStats
	var previousCandidates, previousExits, previousProbes, previousDeferrals, previousRecovery uint64
	var lastGuard time.Time
	var previousFEC fcnv3.FECStats
	var lastFEC, lastPacing time.Time
	var previousPacing [4]uint64
	for {
		stats := n.server.ConnectionStats()
		quality := n.server.SampleQuality()
		peak = max(peak, quality.Stalled)
		if time.Since(lastQuality) >= time.Minute {
			n.reportQuality(nodeID, stats, quality, peak)
			lastQuality = time.Now()
			peak = 0
		}
		if path != "" {
			err := nodestats.Write(path, stats)
			if err != nil && !writeFailed {
				log.WithError(err).Warn("FCN v3 status snapshot unavailable")
			}
			writeFailed = err != nil
		}
		current := nodestats.Level(stats)
		if current != level && current != "正常" {
			log.WithField("node_id", nodeID).Warn("FCN v3 " + current)
		}
		level = current
		fec := n.server.FECStats()
		// H can have recovery cycles on a stream-only connection. Report
		// them independently of UDP negotiation and avoid per-packet logs.
		pacing := [4]uint64{fec.SendStalls, fec.SendStallUS, fec.BacklogRounds, fec.RecoveryCycles}
		if pacing != previousPacing && time.Since(lastPacing) >= time.Minute {
			log.WithFields(log.Fields{"node_id": nodeID,
				"send_stalls": fec.SendStalls, "send_stall_us": fec.SendStallUS,
				"backlog_rounds": fec.BacklogRounds, "recovery_cycles": fec.RecoveryCycles,
			}).Info("FCN v3.2 pacing")
			previousPacing = pacing
			lastPacing = time.Now()
		}
		fec.SendStalls, fec.SendStallUS, fec.BacklogRounds, fec.RecoveryCycles = 0, 0, 0, 0
		if (previousCandidates != fec.QueueCandidates || previousExits != fec.QueueExits || previousProbes != fec.SteadyProbes || previousDeferrals != fec.ProbeDeferrals || previousRecovery != fec.RecoveryProbes) && time.Since(lastGuard) >= time.Minute {
			log.WithFields(log.Fields{"node_id": nodeID, "long_rtt_paths": fec.LongPaths,
				"queue_candidates": fec.QueueCandidates, "queue_exits": fec.QueueExits,
				"steady_probes": fec.SteadyProbes, "probe_deferrals": fec.ProbeDeferrals, "recovery_probes": fec.RecoveryProbes}).Info("FCN v3.2 stream control")
			previousCandidates, previousExits, previousProbes = fec.QueueCandidates, fec.QueueExits, fec.SteadyProbes
			previousDeferrals, previousRecovery = fec.ProbeDeferrals, fec.RecoveryProbes
			lastGuard = time.Now()
		}
		if time.Since(lastFEC) >= time.Minute {
			fec.QueueCandidates, fec.QueueExits, fec.SteadyProbes, fec.ProbeDeferrals, fec.RecoveryProbes = 0, 0, 0, 0, 0 // Reported separately for stream-only connections.
			if fec.Negotiated > 0 && fec != previousFEC {
				log.WithFields(log.Fields{"node_id": nodeID, "negotiated": fec.Negotiated, "legacy": fec.Legacy, "protected": fec.Protected,
					"cold_starts": fec.ColdStarts, "reply_released": fec.ReplyReleased, "reply_expired": fec.ReplyExpired, "reply_evicted": fec.ReplyEvicted, "reply_max_wait_us": fec.ReplyMaxWaitUS,
					"reply_queues": fec.ReplyQueues, "dense_reply_queues": fec.DenseReplyQueues, "reply_waits": fec.ReplyWaits,
					"ramp_negotiated": fec.RampNegotiated, "ramp_accelerations": fec.RampAccelerations, "ramp_limits": fec.RampLimits, "ramp_assists": fec.RampAssists,
					"queue_negotiated": fec.QueueNegotiated, "receive_handoffs": fec.ReceiveHandoffs, "reply_deferrals": fec.ReplyDeferrals,
					"group_hints": fec.GroupHints, "hint_overruns": fec.HintOverruns, "repair_deferrals": fec.RepairDeferrals,
					"launch_rounds": fec.LaunchRounds, "timed_recalls": fec.TimedRecalls, "timed_shards": fec.TimedShards,
					"burst_reservations": fec.BurstReservations, "burst_readers": fec.BurstReaders, "burst_waits": fec.BurstWaits,
					"interleaved": fec.Interleaved, "repair_sent": fec.RepairSent, "repair_skipped": fec.RepairSkipped,
					"dual_negotiated": fec.DualNegotiated, "second_sent": fec.SecondSent, "two_recovered_groups": fec.TwoRecovered,
					"extra_bytes": fec.ExtraBytes, "recovered": fec.Recovered, "duplicates": fec.Duplicates, "invalid": fec.Invalid}).Info("FCN v3 UDP recovery")
				previousFEC, lastFEC = fec, time.Now()
			}
		}
		if stats != previous && time.Since(logged) >= time.Minute {
			logged = time.Now()
			log.WithFields(log.Fields{"node_id": nodeID, "active": stats.Active, "peak": stats.Peak,
				"streams": stats.Streams, "max_streams": stats.MaxStreams, "udp_streams": stats.UDPStreams, "peak_streams": stats.PeakStreams, "waiting": stats.Waiting,
				"stream_accepted": stats.Admitted, "stream_released": stats.Returned, "queued": stats.Queued, "queue_full": stats.QueueFull, "queue_expired": stats.QueueExpired,
				"auth_failed": stats.AuthFailed, "setup_timeouts": stats.SetupTimeouts, "udp_oversize": stats.Oversize,
				"max": stats.MaxConnections, "max_per_ip": stats.MaxConnectionsPerIP, "idle_seconds": stats.IdleTimeoutSeconds,
				"accepted": stats.Accepted, "released": stats.Released, "global_rejected": stats.GlobalRejected, "source_rejected": stats.SourceRejected}).Info("FCN v3 QUIC capacity")
			previous = stats
		}
		select {
		case <-n.done:
			return
		case <-ticker.C:
		}
	}
}

func (n *fcnV3Node) stop() {
	n.stopOnce.Do(func() {
		_ = n.server.Close()
		_ = n.socket.Close()
	})
}

func (n *fcnV3Node) close() {
	n.stop()
	<-n.done
}

func (v *V2Core) delFCNV3(tag string) bool {
	v.fcnMu.Lock()
	n := v.fcnV3Nodes[tag]
	delete(v.fcnV3Nodes, tag)
	v.fcnMu.Unlock()
	if n == nil {
		return false
	}
	n.close()
	return true
}

func fcnV3Accounts(users []panel.UserInfo) (map[string]fcnV3Account, error) {
	accounts := make(map[string]fcnV3Account, len(users))
	for _, user := range users {
		credential, err := fcnv3.CredentialFromUUID(user.Uuid)
		if err != nil || user.Id <= 0 {
			return nil, errors.New("invalid FCN v3 panel account")
		}
		if _, exists := accounts[credential.ID]; exists {
			return nil, errors.New("duplicate FCN v3 panel account")
		}
		accounts[credential.ID] = fcnV3Account{credential: credential, uid: user.Id}
	}
	return accounts, nil
}

// FCNV3LimiterUsers preserves panel UID and limits while using the same opaque
// user key in the limiter, dispatcher, and traffic-counter maps.
func FCNV3LimiterUsers(users []panel.UserInfo) ([]panel.UserInfo, error) {
	identities := append([]panel.UserInfo(nil), users...)
	seen := make(map[string]struct{}, len(identities))
	for i := range identities {
		credential, err := fcnv3.CredentialFromUUID(identities[i].Uuid)
		if err != nil || identities[i].Id <= 0 {
			return nil, errors.New("invalid FCN v3 panel account")
		}
		if _, exists := seen[credential.ID]; exists {
			return nil, errors.New("duplicate FCN v3 panel account")
		}
		seen[credential.ID] = struct{}{}
		identities[i].Uuid = credential.ID
	}
	return identities, nil
}

func (v *V2Core) ReplaceFCNV3Users(tag string, users []panel.UserInfo) error {
	n := v.fcnV3Node(tag)
	if n == nil {
		return errors.New("FCN v3 node not found")
	}
	accounts, err := fcnV3Accounts(users)
	if err != nil {
		return err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.publishAccounts(v.users, accounts)
}

func (n *fcnV3Node) updateAccounts(owners *UserMap, accounts map[string]fcnV3Account, remove bool) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	next := make(map[string]fcnV3Account, len(n.accounts)+len(accounts))
	for id, account := range n.accounts {
		next[id] = account
	}
	for id, account := range accounts {
		if remove {
			delete(next, id)
		} else {
			next[id] = account
		}
	}
	return n.publishAccounts(owners, next)
}

// Caller holds n.mu, which also holds a newly authenticated request at the
// dispatch boundary until its UID is ready. Old UID mappings stay available
// to report bytes already counted when an account was revoked or rotated.
func (n *fcnV3Node) publishAccounts(owners *UserMap, next map[string]fcnV3Account) error {
	owners.mapLock.Lock()
	defer owners.mapLock.Unlock()
	credentials := make([]fcnv3.Credential, 0, len(next))
	for id, account := range next {
		if prior := owners.uidMap[format.UserTag(n.tag, id)]; prior != 0 && prior != account.uid {
			return errors.New("FCN v3 account UUID cannot be assigned to a different UID")
		}
		credentials = append(credentials, account.credential)
	}
	if err := n.server.ReplaceCredentials(credentials); err != nil {
		return err
	}
	for id, account := range next {
		owners.uidMap[format.UserTag(n.tag, id)] = account.uid
	}
	n.accounts = next
	return nil
}

var fcnV3ReservedTargetRanges = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"), netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001::/23"), netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("3fff::/20"),
}

func fcnV3PublicTarget(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
		return false
	}
	for _, prefix := range fcnV3ReservedTargetRanges {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

func (n *fcnV3Node) resolve(setup context.Context, domain string) ([]net.IP, error) {
	select {
	case n.dnsSlots <- struct{}{}:
	case <-setup.Done():
		return nil, setup.Err()
	}
	type result struct {
		ips []net.IP
		err error
	}
	completed := make(chan result, 1)
	go func() {
		defer func() { <-n.dnsSlots }()
		// Xray's DNS feature carries the configured server and domain policies.
		ips, _, err := n.dns.LookupIP(domain, dns.IPOption{IPv4Enable: true, IPv6Enable: true})
		completed <- result{ips, err}
	}()
	select {
	case result := <-completed:
		return result.ips, result.err
	case <-setup.Done():
		return nil, setup.Err()
	}
}

func (n *fcnV3Node) dispatch(v *xcore.Instance, setup, lifetime context.Context, request fcnv3.DispatchRequest) (net.Conn, error) {
	if setup.Err() != nil || lifetime.Err() != nil {
		return nil, context.Canceled
	}
	n.mu.Lock()
	_, authorized := n.accounts[request.Account]
	n.mu.Unlock()
	if !authorized || request.Peer == nil || request.Network != "tcp" && request.Network != "udp" {
		return nil, fcnv3.ErrRejected
	}
	source, err := xn.ParseDestination("tcp:" + request.Peer.String())
	if err != nil || !source.IsValid() || !source.Address.Family().IsIP() {
		return nil, fcnv3.ErrRejected
	}
	target, err := xn.ParseDestination(request.Network + ":" + request.Target)
	if err != nil || !target.IsValid() || target.Port == 0 {
		return nil, fcnv3.ErrRejected
	}
	lifetime = session.ContextWithInbound(lifetime, &session.Inbound{
		Tag: n.tag, Name: n.protocol, Source: source,
		User: &protocol.MemoryUser{Email: format.UserTag(n.tag, request.Account)},
	})
	if target.Address.Family().IsDomain() {
		answers, err := n.resolve(setup, target.Address.Domain())
		n.metrics.dns.record(err != nil || len(answers) == 0, err, setup.Err())
		if err != nil || len(answers) == 0 {
			return nil, fcnv3.ErrRejected
		}
		for _, answer := range answers {
			ip, _ := netip.AddrFromSlice(answer)
			if !fcnV3PublicTarget(ip) {
				return nil, fcnv3.ErrRejected
			}
		}
		// Keep the domain available to Xray routing while pinning the actual
		// outbound target to the screened DNS answer.
		lifetime = session.ContextWithOutbounds(lifetime, []*session.Outbound{{RouteTarget: target}})
		target.Address = xn.IPAddress(answers[0])
	} else {
		ip, _ := netip.AddrFromSlice(target.Address.IP())
		if !fcnV3PublicTarget(ip) {
			return nil, fcnv3.ErrRejected
		}
	}
	if err := setup.Err(); err != nil {
		return nil, err
	}
	// Interrupt a blocked dispatch on setup expiry without shortening a live tunnel.
	lifetime, cancelDial := context.WithCancel(lifetime)
	stopSetup := context.AfterFunc(setup, cancelDial)
	lifetime, writer := dispatcher.WithUplinkWriter(lifetime)
	conn, err := xcore.Dial(lifetime, v, target)
	stopSetup()
	udp := target.Network == xn.Network_UDP
	stage := &n.metrics.tcp
	if udp {
		stage = &n.metrics.udp
	}
	stage.record(err != nil || setup.Err() != nil || lifetime.Err() != nil || *writer == nil, err, setup.Err())
	if err != nil {
		cancelDial()
		return nil, err
	}
	if setup.Err() != nil || lifetime.Err() != nil || *writer == nil {
		cancelDial()
		_ = conn.Close()
		return nil, fcnv3.ErrRejected
	}
	return &fcnV3DispatchConn{Conn: conn, cancel: cancelDial, uplink: *writer, udp: udp, metrics: &n.metrics}, nil
}

type fcnV3DispatchConn struct {
	metrics *outboundMetrics
	first   sync.Once
	cancel  context.CancelFunc
	net.Conn
	uplink buf.Writer
	udp    bool
}

func (c *fcnV3DispatchConn) Close() error {
	if c.cancel != nil {
		c.cancel()
	}
	return c.Conn.Close()
}
func (c *fcnV3DispatchConn) CloseWrite() error { return common.Close(c.uplink) }

func (c *fcnV3DispatchConn) Write(payload []byte) (int, error) {
	if !c.udp {
		return c.Conn.Write(payload)
	}
	if len(payload) > fcnv3.MaxUDPPayload {
		return 0, fcnv3.ErrUDPPayloadTooLarge
	}
	packet := buf.New()
	_, _ = packet.Write(payload)
	if err := c.uplink.WriteMultiBuffer(buf.MultiBuffer{packet}); err != nil {
		return 0, err
	}
	return len(payload), nil
}

// WriteFCNBatch preserves Xray routing and one buffer per datagram.
func (c *fcnV3DispatchConn) WriteFCNBatch(packets [][]byte) error {
	if !c.udp {
		return io.ErrShortWrite
	}
	for _, p := range packets {
		if len(p) > fcnv3.MaxUDPPayload {
			return fcnv3.ErrUDPPayloadTooLarge
		}
	}
	mb := make(buf.MultiBuffer, 0, len(packets))
	for _, p := range packets {
		b := buf.New()
		_, _ = b.Write(p)
		mb = append(mb, b)
	}
	return c.uplink.WriteMultiBuffer(mb)
}
