package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"io"
	"net"
	"testing"
	"time"
)

// throttled models a link with fixed bandwidth and one-way delay.
type throttled struct {
	net.Conn
	rate float64
	next time.Time
}

func (t *throttled) Write(p []byte) (int, error) {
	now := time.Now()
	if t.next.Before(now) {
		t.next = now
	}
	t.next = t.next.Add(time.Duration(float64(len(p)) / t.rate * 1e9))
	time.Sleep(time.Until(t.next))
	return t.Conn.Write(p)
}

func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	a, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	b, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	return a, b
}

// upload sends size random bytes over links of the given MB/s; the target replies with their hash.
func upload(t *testing.T, size int, kill bool, rates ...float64) float64 {
	target, _ := net.Listen("tcp", "127.0.0.1:0")
	defer target.Close()
	go func() {
		c, err := target.Accept()
		if err != nil {
			return
		}
		h := sha256.New()
		io.Copy(h, c)
		c.Write(h.Sum(nil))
		c.Close()
	}()
	srv := newSession(func(st *stream, addr string) { dialTarget(st, addr, true) })
	cli := newSession(nil)
	var first net.Conn
	for _, r := range rates {
		a, b := tcpPair(t)
		if first == nil {
			first = a
		}
		go srv.run("s", b)
		go cli.run("c", &throttled{Conn: a, rate: r * 1e6})
	}
	time.Sleep(50 * time.Millisecond)
	app, local := tcpPair(t)
	go cli.open(target.Addr().String(), local)
	data := make([]byte, size)
	rand.Read(data)
	start := time.Now()
	if kill {
		time.AfterFunc(400*time.Millisecond, func() { first.Close() })
	}
	go func() { app.Write(data); app.(*net.TCPConn).CloseWrite() }()
	app.SetReadDeadline(time.Now().Add(60 * time.Second))
	got, err := io.ReadAll(app)
	if err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256(data)
	if !bytes.Equal(got, want[:]) {
		t.Fatalf("corrupted transfer: got %d byte reply", len(got))
	}
	return float64(size) / 1e6 / time.Since(start).Seconds()
}

func TestMergeAddsBandwidth(t *testing.T) {
	slow, fast := upload(t, 8e6, false, 5), upload(t, 30e6, false, 15)
	both := upload(t, 40e6, false, 5, 15)
	t.Logf("slow %.1f, fast %.1f, merged %.1f MB/s", slow, fast, both)
	if both < 0.85*(slow+fast) {
		t.Fatal("merging does not add up")
	}
}

func TestLinkDiesMidUpload(t *testing.T) {
	t.Logf("%.1f MB/s with the fast link killed mid-upload", upload(t, 20e6, true, 20, 8))
}

func TestBlocksPrivateTargets(t *testing.T) {
	for _, a := range []string{"127.0.0.1:80", "[::1]:80", "10.0.0.1:80", "169.254.169.254:80", "100.64.0.1:22", "[::ffff:127.0.0.1]:80"} {
		if publicOnly("tcp", a, nil) == nil {
			t.Errorf("%s should be blocked", a)
		}
	}
	if publicOnly("tcp", "1.1.1.1:443", nil) != nil {
		t.Error("public address blocked")
	}
}
