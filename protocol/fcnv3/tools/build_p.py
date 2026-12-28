"""P-only temporary dependency. Keep pinned input checks and L loss feedback."""
import sys
import build_queue as base
from build_ramp import once

prepare_l = base.prepare


def prepare(root, destination, env):
    dep = prepare_l(root, destination, env)
    path = dep / 'datagram_queue.go'
    s = once(path.read_text(), 'sendMx    sync.Mutex', '''sendMx    sync.Mutex
    fcnP bool
    waiting int''')
    s = once(s, 'h.sendQueue.PushBack(f)', '''h.sendQueue.PushBack(f)
            // Pop notifications can coalesce on the capacity-one channel.
            // Pass a wake to another blocked writer while space remains.
            if h.fcnP && h.waiting>0 && h.sendQueue.Len()<maxDatagramSendQueueLen {
                select {case h.sent<-struct{}{}: default:}
            }''')
    s = once(s, 'h.sendMx.Unlock()\n\t\tselect {', '''p := h.fcnP
        if p {
            h.waiting++
            if h.waiting==1 { h.hasData() }
        }
        h.sendMx.Unlock()
\t\tselect {''')
    s = once(s,'case <-h.closed:\n\t\t\treturn h.closeErr','''case <-h.closed:
            if p {h.sendMx.Lock(); h.waiting--; h.sendMx.Unlock()}
            return h.closeErr''')
    s = once(s, 'h.sendMx.Lock()\n\t}', '''h.sendMx.Lock()
        if p {h.waiting--}
    }''')
    s = once(s, '_ = h.sendQueue.PopFront()', '''_ = h.sendQueue.PopFront()
    if h.fcnP && h.waiting==0 {return}''')
    path.write_text(s+'''
func (c *Conn) EnableFCNP() {
    if q:=c.datagramQueue; q!=nil {
        q.sendMx.Lock()
        q.fcnP=true
        q.sendMx.Unlock()
    }
}
''')
    path=dep/'http3/state_tracking_stream.go'
    path.write_text(path.read_text()+'''
// Only drain already queued frames. The caller owns the sole receiver.
func (s *Stream) DrainFCN(dst [][]byte) int {
    t,ok:=s.datagramStream.(*stateTrackingStream)
    if !ok {return 0}
    t.mx.Lock()
    n:=copy(dst,t.queue)
    for i:=0;i<n;i++ { t.queue[i]=nil }
    t.queue=t.queue[n:]
    t.mx.Unlock()
    return n
}
''')
    return dep


if __name__=='__main__':
    base.prepare=prepare
    sys.exit(base.main(sys.argv[1:]))
