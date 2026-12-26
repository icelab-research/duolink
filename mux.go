package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

// one session = many links (ssh channels over different interfaces) carrying many streams (tcp connections).
// any frame may travel on any link; data carries its stream offset so the far side can reorder it.
// frame: type(1) stream(4) offset(8) length(4) payload

const (
	fOpen    = 1 // payload: host:port
	fData    = 2 // offset: position of payload in the stream
	fFin     = 3 // offset: final stream length
	fAck     = 4 // offset: bytes the far app has consumed (stream flow control)
	fReset   = 5
	fLinkAck = 6 // offset: frames received on this link so far
	fPing    = 7

	hdrLen       = 17
	maxPayload   = 32 << 10
	streamWindow = 16 << 20
	queueFrames  = 16
	minInflight  = 256 << 10
	linkTimeout  = 12 * time.Second
	orphanAfter  = 45 * time.Second
)

type frame struct {
	typ     byte
	stream  uint32
	off     uint64
	payload []byte

	sentAt      time.Time
	delivered   int64
	deliveredAt time.Time
}

func (f *frame) size() int64 { return int64(hdrLen + len(f.payload)) }

type session struct {
	mu      sync.Mutex
	cond    *sync.Cond
	ctrl    []*frame
	data    []*frame
	links   map[*link]struct{}
	streams map[uint32]*stream
	gone    map[uint32]struct{}
	nextID  uint32
	closed  bool
	lastUp  time.Time
	// set on the server: dials the target when an open frame arrives
	onOpen func(*stream, string)
}

func newSession(onOpen func(*stream, string)) *session {
	s := &session{links: map[*link]struct{}{}, streams: map[uint32]*stream{}, gone: map[uint32]struct{}{}, onOpen: onOpen, lastUp: time.Now()}
	s.cond = sync.NewCond(&s.mu)
	go s.watch()
	return s
}

// watch pings links, drops stalled ones and gives up on streams once no link has existed for a while.
func (s *session) watch() {
	for range time.Tick(2 * time.Second) {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return
		}
		now := time.Now()
		for l := range s.links {
			s.lastUp = now
			if len(l.unacked) > 0 && now.Sub(l.progress) > linkTimeout {
				l.conn.Close()
			} else if len(l.unacked) == 0 {
				l.ping = true
			}
		}
		if now.Sub(s.lastUp) > orphanAfter {
			for _, st := range s.streams {
				st.failLocked()
			}
			s.ctrl, s.data = nil, nil
			if s.onOpen != nil {
				s.closed = true
			}
		}
		s.cond.Broadcast()
		s.mu.Unlock()
	}
}

func (s *session) hasLinks() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.links) > 0
}

type link struct {
	s                                         *session
	name                                      string
	conn                                      io.ReadWriteCloser
	unacked                                   []*frame
	inflight, sentBytes, recvBytes, delivered int64
	deliveredAt, progress                     time.Time
	recvFrames, sentAcked                     uint64
	ping, dead                                bool
	// two-bucket windows, so estimates follow a changing radio link
	bw, bwPrev   float64
	rtt, rttPrev time.Duration
	rotated      time.Time
}

// limit is roughly twice the bandwidth-delay product: keeps a slow link full without parking data on it.
func (l *link) limit() int64 {
	rtt := l.minRTT()
	return max(minInflight, int64(2*max(l.bw, l.bwPrev)*rtt.Seconds()))
}

func (l *link) minRTT() time.Duration {
	if l.rttPrev > 0 && (l.rtt == 0 || l.rttPrev < l.rtt) {
		return l.rttPrev
	}
	return l.rtt
}

// run serves the link until it breaks; whatever the peer had not confirmed is requeued for other links.
func (s *session) run(name string, conn io.ReadWriteCloser) error {
	now := time.Now()
	l := &link{s: s, name: name, conn: conn, progress: now, deliveredAt: now, rotated: now}
	s.mu.Lock()
	s.links[l] = struct{}{}
	s.lastUp = now
	s.mu.Unlock()
	go l.writeLoop()
	err := l.readLoop()
	conn.Close()
	s.mu.Lock()
	l.dead = true
	delete(s.links, l)
	var ctrl, data []*frame
	for _, f := range l.unacked {
		switch f.typ {
		case fPing:
		case fData:
			data = append(data, f)
		default:
			ctrl = append(ctrl, f)
		}
	}
	l.unacked = nil
	s.ctrl = append(ctrl, s.ctrl...)
	s.data = append(data, s.data...)
	s.cond.Broadcast()
	s.mu.Unlock()
	return err
}

func (l *link) writeLoop() {
	s := l.s
	w := bufio.NewWriterSize(l.conn, maxPayload+4*hdrLen)
	for {
		s.mu.Lock()
		var f *frame
		var ack uint64
		for {
			if l.dead || s.closed {
				s.mu.Unlock()
				l.conn.Close()
				return
			}
			if l.recvFrames > l.sentAcked {
				ack = l.recvFrames
				l.sentAcked = ack
			}
			if len(s.ctrl) > 0 {
				f, s.ctrl = s.ctrl[0], s.ctrl[1:]
			} else if len(s.data) > 0 && l.inflight < l.limit() {
				f, s.data = s.data[0], s.data[1:]
			} else if l.ping {
				f = &frame{typ: fPing}
			}
			if f != nil || ack > 0 {
				break
			}
			s.cond.Wait()
		}
		if f != nil {
			// copy: a requeued frame may still be referenced by a dying link's writer
			c := *f
			f = &c
			f.sentAt = time.Now()
			if len(l.unacked) == 0 {
				l.progress, l.deliveredAt = f.sentAt, f.sentAt
			}
			f.delivered, f.deliveredAt = l.delivered, l.deliveredAt
			l.ping = false
			l.unacked = append(l.unacked, f)
			l.inflight += f.size()
			l.sentBytes += f.size()
			s.cond.Broadcast()
		}
		s.mu.Unlock()
		if ack > 0 {
			writeFrame(w, &frame{typ: fLinkAck, off: ack})
		}
		if f != nil {
			writeFrame(w, f)
		}
		if w.Flush() != nil {
			l.conn.Close()
			return
		}
	}
}

func writeFrame(w *bufio.Writer, f *frame) {
	var h [hdrLen]byte
	h[0] = f.typ
	binary.BigEndian.PutUint32(h[1:], f.stream)
	binary.BigEndian.PutUint64(h[5:], f.off)
	binary.BigEndian.PutUint32(h[13:], uint32(len(f.payload)))
	w.Write(h[:])
	w.Write(f.payload)
}

func (l *link) readLoop() error {
	s := l.s
	r := bufio.NewReaderSize(l.conn, 64<<10)
	var acked uint64
	for {
		var h [hdrLen]byte
		if _, err := io.ReadFull(r, h[:]); err != nil {
			return err
		}
		f := &frame{typ: h[0], stream: binary.BigEndian.Uint32(h[1:]), off: binary.BigEndian.Uint64(h[5:])}
		n := binary.BigEndian.Uint32(h[13:])
		if n > maxPayload {
			return errors.New("oversized frame")
		}
		f.payload = make([]byte, n)
		if _, err := io.ReadFull(r, f.payload); err != nil {
			return err
		}
		s.mu.Lock()
		if f.typ == fLinkAck {
			if f.off < acked || f.off-acked > uint64(len(l.unacked)) {
				s.mu.Unlock()
				return errors.New("bad link ack")
			}
			l.confirm(int(f.off - acked))
			acked = f.off
		} else {
			l.recvFrames++
			l.recvBytes += f.size()
			s.handle(f)
		}
		s.cond.Broadcast()
		s.mu.Unlock()
	}
}

func (l *link) confirm(n int) {
	if n == 0 {
		return
	}
	now := time.Now()
	full := l.inflight >= l.limit()*3/4
	last := l.unacked[n-1]
	for i, f := range l.unacked[:n] {
		l.inflight -= f.size()
		l.delivered += f.size()
		l.unacked[i] = nil
	}
	l.unacked = l.unacked[n:]
	l.progress, l.deliveredAt = now, now
	// only a busy link says anything new about capacity, so estimates do not age while idle
	if full && now.Sub(l.rotated) > 5*time.Second {
		l.bwPrev, l.bw, l.rttPrev, l.rtt, l.rotated = l.bw, 0, l.rtt, 0, now
	}
	if rtt := now.Sub(last.sentAt); l.rtt == 0 || rtt < l.rtt {
		l.rtt = rtt
	}
	if dt := now.Sub(last.deliveredAt); dt > time.Millisecond {
		l.bw = max(l.bw, float64(l.delivered-last.delivered)/dt.Seconds())
	}
}

type stream struct {
	s    *session
	id   uint32
	conn net.Conn
	// send side
	sent, acked uint64
	sendDone    bool
	// receive side
	next, consumed, ackedOut uint64
	early                    map[uint64][]byte
	ready                    [][]byte
	fin                      int64
	recvDone                 bool
	opened, dead             bool
}

func (s *session) newStreamLocked(id uint32) *stream {
	st := &stream{s: s, id: id, early: map[uint64][]byte{}, fin: -1}
	s.streams[id] = st
	return st
}

// open starts a client stream to target and pumps conn through it until both sides finish.
func (s *session) open(target string, conn net.Conn) {
	s.mu.Lock()
	s.nextID++
	st := s.newStreamLocked(s.nextID)
	st.opened, st.conn = true, conn
	s.ctrl = append(s.ctrl, &frame{typ: fOpen, stream: st.id, payload: []byte(target)})
	s.cond.Broadcast()
	s.mu.Unlock()
	st.pump()
}

func (s *session) handle(f *frame) {
	if f.typ == fPing {
		return
	}
	st := s.streams[f.stream]
	if st == nil {
		// frames can overtake the open, so the server creates the stream on whichever arrives first
		if _, old := s.gone[f.stream]; old || s.onOpen == nil || f.typ == fReset || f.typ == fAck {
			return
		}
		st = s.newStreamLocked(f.stream)
	}
	switch f.typ {
	case fOpen:
		if !st.opened && s.onOpen != nil {
			st.opened = true
			go s.onOpen(st, string(f.payload))
		}
	case fData:
		if f.off < st.next || f.off > st.consumed+2*streamWindow {
			return
		}
		st.early[f.off] = f.payload
		for p, ok := st.early[st.next]; ok; p, ok = st.early[st.next] {
			delete(st.early, st.next)
			st.next += uint64(len(p))
			st.ready = append(st.ready, p)
		}
	case fFin:
		st.fin = int64(f.off)
	case fAck:
		st.acked = max(st.acked, f.off)
	case fReset:
		st.failLocked()
	}
}

func (st *stream) failLocked() {
	st.dead = true
	if st.conn != nil {
		st.conn.Close()
	}
	st.removeLocked()
}

func (st *stream) removeLocked() {
	delete(st.s.streams, st.id)
	st.s.gone[st.id] = struct{}{}
	st.s.cond.Broadcast()
}

func (st *stream) reset() {
	s := st.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if !st.dead {
		s.ctrl = append(s.ctrl, &frame{typ: fReset, stream: st.id})
		st.failLocked()
	}
}

func (st *stream) pump() {
	done := make(chan struct{})
	go func() { st.recvLoop(); close(done) }()
	st.sendLoop()
	<-done
	st.conn.Close()
	st.s.mu.Lock()
	if !st.dead {
		st.removeLocked()
	}
	st.s.mu.Unlock()
}

func (st *stream) sendLoop() {
	s := st.s
	for {
		buf := make([]byte, maxPayload)
		n, err := st.conn.Read(buf)
		s.mu.Lock()
		for n > 0 && !st.dead && (len(s.data) >= queueFrames || st.sent-st.acked >= streamWindow) {
			s.cond.Wait()
		}
		if st.dead {
			s.mu.Unlock()
			return
		}
		if n > 0 {
			s.data = append(s.data, &frame{typ: fData, stream: st.id, off: st.sent, payload: buf[:n]})
			st.sent += uint64(n)
		}
		if err == io.EOF {
			s.ctrl = append(s.ctrl, &frame{typ: fFin, stream: st.id, off: st.sent})
		}
		s.cond.Broadcast()
		s.mu.Unlock()
		if err == io.EOF {
			return
		}
		if err != nil {
			st.reset()
			return
		}
	}
}

func (st *stream) recvLoop() {
	s := st.s
	for {
		s.mu.Lock()
		for !st.dead && len(st.ready) == 0 && !(st.fin >= 0 && st.next >= uint64(st.fin)) {
			s.cond.Wait()
		}
		if st.dead {
			s.mu.Unlock()
			return
		}
		batch := st.ready
		st.ready = nil
		s.mu.Unlock()
		if len(batch) == 0 {
			if c, ok := st.conn.(interface{ CloseWrite() error }); ok {
				c.CloseWrite()
			}
			return
		}
		for _, p := range batch {
			if _, err := st.conn.Write(p); err != nil {
				st.reset()
				return
			}
			s.mu.Lock()
			st.consumed += uint64(len(p))
			if st.consumed-st.ackedOut >= streamWindow/16 {
				st.ackedOut = st.consumed
				s.ctrl = append(s.ctrl, &frame{typ: fAck, stream: st.id, off: st.consumed})
				s.cond.Broadcast()
			}
			s.mu.Unlock()
		}
	}
}
