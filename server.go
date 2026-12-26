package main

import (
	"errors"
	"io"
	"log"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// serve listens on a private unix socket; ssh is the only way in, so no port is opened.
func serve() error {
	home, _ := os.UserHomeDir()
	path := filepath.Join(home, ".duolink", "sock")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	os.Remove(path)
	ln, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	os.Chmod(path, 0o600)
	var mu sync.Mutex
	sessions := map[[16]byte]*session{}
	for {
		c, err := ln.Accept()
		if err != nil {
			return err
		}
		go func() {
			var id [16]byte
			c.SetReadDeadline(time.Now().Add(15 * time.Second))
			if _, err := io.ReadFull(c, id[:]); err != nil {
				c.Close()
				return
			}
			c.SetReadDeadline(time.Time{})
			mu.Lock()
			for k, s := range sessions {
				s.mu.Lock()
				if s.closed {
					delete(sessions, k)
				}
				s.mu.Unlock()
			}
			s := sessions[id]
			if s == nil {
				s = newSession(func(st *stream, addr string) { dialTarget(st, addr, false) })
				sessions[id] = s
			}
			mu.Unlock()
			log.Printf("link closed: %v", s.run("server", c))
		}()
	}
}

// publicOnly stops websites from reaching the server's own services through the tunnel.
func publicOnly(_, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return err
	}
	ip := ap.Addr().Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || netip.MustParsePrefix("100.64.0.0/10").Contains(ip) {
		return errors.New("private address blocked")
	}
	return nil
}

func dialTarget(st *stream, addr string, allowPrivate bool) {
	d := net.Dialer{Timeout: 15 * time.Second}
	if !allowPrivate {
		d.Control = publicOnly
	}
	c, err := d.Dial("tcp", addr)
	if err != nil {
		st.reset()
		return
	}
	st.s.mu.Lock()
	dead := st.dead
	st.conn = c
	st.s.mu.Unlock()
	if dead {
		c.Close()
		return
	}
	st.pump()
}
