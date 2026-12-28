"""Q retains L's unmodified QUIC send queue. Only patch receive paths."""
import sys
import build_queue as base
from build_ramp import once

prepare_l = base.prepare


def prepare(root, destination, env):
    dep = prepare_l(root, destination, env)
    queue = dep / 'datagram_queue.go'
    text = once(queue.read_text(), 'burstReaders int', 'burstReaders, fcnQReaders int')
    text = once(text, 'limit = 384', '''limit = 384
        if h.fcnQReaders > 0 { limit = 768 }''')
    queue.write_text(text + '''
func (c *Conn) ReserveFCNQReceive() func() {
    q:=c.datagramQueue
    q.rcvMx.Lock()
    q.fcnQReaders++
    q.rcvMx.Unlock()
    return sync.OnceFunc(func(){
        q.rcvMx.Lock()
        q.fcnQReaders--
        q.rcvMx.Unlock()
    })
}
''')
    path = dep / 'http3/state_tracking_stream.go'
    s = once(path.read_text(), 'burstReaders int', 'burstReaders int\n\tfcnQReaders int')
    s = once(s, 'limit = 384', '''limit = 384
        if s.fcnQReaders > 0 { limit = 768 }''')
    path.write_text(s + """
func (s *RequestStream) ReserveFCNQ() func() {
    t,ok:=s.str.datagramStream.(*stateTrackingStream)
    if !ok { return nil }
    release:=s.ReservePacedDatagramBurst()
    if release==nil {return nil}
    done:=s.str.conn.conn.ReserveFCNQReceive()
    t.mx.Lock()
    t.fcnQReaders++
    t.mx.Unlock()
    return sync.OnceFunc(func(){
        t.mx.Lock()
        t.fcnQReaders--
        t.mx.Unlock()
        done()
        release()
    })
}

func (s *RequestStream) DrainFCN(dst [][]byte) int { return s.str.DrainFCN(dst) }

func (s *Stream) DrainFCN(dst [][]byte) int {
    t,ok:=s.datagramStream.(*stateTrackingStream)
    if !ok {return 0}
    t.mx.Lock()
    n:=copy(dst,t.queue)
    for i:=0;i<n;i++ {t.queue[i]=nil}
    t.queue=t.queue[n:]
    t.mx.Unlock()
    return n
}
""")
    return dep


if __name__ == '__main__':
    base.prepare = prepare
    sys.exit(base.main(sys.argv[1:]))
