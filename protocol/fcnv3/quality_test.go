package fcnv3

import "testing"

func TestQualitySamples(t *testing.T) {
	var p trafficSample
	if p.observe(2, 1, true) || p.observe(2, 1, true) || p.observe(3, 1, false) || !p.observe(4, 1, true) || p.observe(5, 2, true) {
		t.Fatal("incorrect progress detection")
	}
	var st StreamStats
	for _, r := range []string{"global_stream_limit", "connection_stream_limit", "udp_stream_limit", "udp_connection_stream_limit", "lease_canceled"} {
		st.denied(r)
	}
	if st.GlobalDenied != 1 || st.ConnectionDenied != 1 || st.UDPGlobalDenied != 1 || st.UDPConnectionDenied != 1 {
		t.Fatal(st)
	}
}
