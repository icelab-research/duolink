package main

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

const (
	socksAddr    = "127.0.0.1:1090"
	statusAddr   = "127.0.0.1:1091"
	connsPerPort = 3 // several ssh connections per interface: each is capped by ssh's 2MB window
)

func configPath(name string) string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".config", "duolink", name)
}

// server reads user@host[:port] from the config file that install.sh writes.
func server() (user, addr string, err error) {
	b, err := os.ReadFile(configPath("server"))
	if err != nil {
		return "", "", err
	}
	user, addr, ok := strings.Cut(strings.TrimSpace(string(b)), "@")
	if !ok || user == "" || addr == "" {
		return "", "", errors.New("~/.config/duolink/server must contain user@host")
	}
	if _, _, err := net.SplitHostPort(addr); err != nil {
		addr = net.JoinHostPort(addr, "22")
	}
	return user, addr, nil
}

// mode is merge, wifi or phone; it is reread so switching needs no restart.
func mode() string {
	b, _ := os.ReadFile(configPath("mode"))
	if m := strings.TrimSpace(string(b)); m == "wifi" || m == "phone" {
		return m
	}
	return "merge"
}

var portRE = regexp.MustCompile(`Hardware Port: (Wi-Fi|iPhone USB)\nDevice: (\S+)`)

// interfaces maps wifi/phone to its device when it has an IPv4 address and the mode allows it.
func interfaces() map[string]string {
	out, _ := exec.Command("/usr/sbin/networksetup", "-listallhardwareports").Output()
	found := map[string]string{}
	for _, m := range portRE.FindAllStringSubmatch(string(out), -1) {
		name := map[string]string{"Wi-Fi": "wifi", "iPhone USB": "phone"}[m[1]]
		if md := mode(); md != "merge" && md != name {
			continue
		}
		ifi, err := net.InterfaceByName(m[2])
		if err != nil {
			continue
		}
		addrs, _ := ifi.Addrs()
		for _, a := range addrs {
			if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil && !n.IP.IsLinkLocalUnicast() {
				found[name] = m[2]
			}
		}
	}
	return found
}

func sshConfig(user, serverAddr string) (*ssh.ClientConfig, error) {
	home, _ := os.UserHomeDir()
	key, err := os.ReadFile(filepath.Join(home, ".ssh", "id_ed25519"))
	if err != nil {
		return nil, err
	}
	signer, err := ssh.ParsePrivateKey(key)
	if err != nil {
		return nil, err
	}
	check, err := knownhosts.New(filepath.Join(home, ".ssh", "known_hosts"))
	if err != nil {
		return nil, err
	}
	// ask only for the key types already trusted for this server
	var algos []string
	var ke *knownhosts.KeyError
	addr, _ := net.ResolveTCPAddr("tcp", serverAddr)
	if errors.As(check(serverAddr, addr, signer.PublicKey()), &ke) {
		for _, w := range ke.Want {
			if t := w.Key.Type(); t == ssh.KeyAlgoRSA {
				algos = append(algos, ssh.KeyAlgoRSASHA512, ssh.KeyAlgoRSASHA256)
			} else {
				algos = append(algos, t)
			}
		}
	}
	if len(algos) == 0 {
		return nil, errors.New("server is not in known_hosts")
	}
	return &ssh.ClientConfig{User: user, Auth: []ssh.AuthMethod{ssh.PublicKeys(signer)}, HostKeyCallback: check, HostKeyAlgorithms: algos, Timeout: 15 * time.Second}, nil
}

type sshLink struct {
	net.Conn
	c *ssh.Client
}

func (l sshLink) Close() error { l.Conn.Close(); return l.c.Close() }

func dialLink(cfg *ssh.ClientConfig, serverAddr, dev string, id [16]byte) (io.ReadWriteCloser, error) {
	ifi, err := net.InterfaceByName(dev)
	if err != nil {
		return nil, err
	}
	d := net.Dialer{Timeout: 15 * time.Second, Control: func(_, _ string, c syscall.RawConn) error {
		var e error
		// IP_BOUND_IF: force this socket out of one interface whatever the default route is
		if err := c.Control(func(fd uintptr) { e = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_IP, 25, ifi.Index) }); err != nil {
			return err
		}
		return e
	}}
	raw, err := d.Dial("tcp4", serverAddr)
	if err != nil {
		return nil, err
	}
	raw.SetDeadline(time.Now().Add(20 * time.Second))
	cc, chans, reqs, err := ssh.NewClientConn(raw, serverAddr, cfg)
	if err != nil {
		raw.Close()
		return nil, err
	}
	raw.SetDeadline(time.Time{})
	client := ssh.NewClient(cc, chans, reqs)
	ch, err := client.Dial("unix", "/home/"+cfg.User+"/.duolink/sock")
	if err != nil {
		client.Close()
		return nil, err
	}
	if _, err := ch.Write(id[:]); err != nil {
		client.Close()
		return nil, err
	}
	return sshLink{ch, client}, nil
}

func runClient() error {
	user, addr, err := server()
	if err != nil {
		return err
	}
	cfg, err := sshConfig(user, addr)
	if err != nil {
		return err
	}
	var id [16]byte
	rand.Read(id[:])
	s := newSession(nil)
	ln, err := net.Listen("tcp", socksAddr)
	if err != nil {
		return err
	}
	go manageLinks(s, cfg, addr, id)
	go serveStatus(s)
	log.Printf("ready on %s", socksAddr)
	for {
		c, err := ln.Accept()
		if err != nil {
			return err
		}
		go func() {
			target, err := socksHandshake(c, s.hasLinks())
			if err != nil {
				c.Close()
				return
			}
			s.open(target, c)
		}()
	}
}

// manageLinks follows plugging, unplugging and mode changes.
func manageLinks(s *session, cfg *ssh.ClientConfig, addr string, id [16]byte) {
	var mu sync.Mutex
	want := map[string]string{}
	running := map[string]bool{}
	for ; ; time.Sleep(2 * time.Second) {
		now := interfaces()
		mu.Lock()
		want = now
		for name, dev := range now {
			for i := range connsPerPort {
				key := fmt.Sprintf("%s/%s/%d", name, dev, i)
				if running[key] {
					continue
				}
				running[key] = true
				go func() {
					for wait := time.Second; ; wait = min(2*wait, 15*time.Second) {
						mu.Lock()
						if want[name] != dev {
							delete(running, key)
							mu.Unlock()
							return
						}
						mu.Unlock()
						conn, err := dialLink(cfg, addr, dev, id)
						if err == nil {
							log.Printf("%s up", key)
							wait = time.Second
							err = s.run(name, conn)
						}
						log.Printf("%s down: %v", key, err)
						time.Sleep(wait)
					}
				}()
			}
		}
		mu.Unlock()
		s.mu.Lock()
		for l := range s.links {
			if now[l.name] == "" {
				l.conn.Close()
			}
		}
		s.mu.Unlock()
	}
}

// socksHandshake accepts SOCKS5 CONNECT. Success is reported before the far side connects, which saves a round trip.
func socksHandshake(c net.Conn, up bool) (string, error) {
	c.SetDeadline(time.Now().Add(10 * time.Second))
	defer c.SetDeadline(time.Time{})
	b := make([]byte, 260)
	if _, err := io.ReadFull(c, b[:2]); err != nil || b[0] != 5 {
		return "", errors.New("not socks5")
	}
	if _, err := io.ReadFull(c, b[:b[1]]); err != nil {
		return "", err
	}
	c.Write([]byte{5, 0})
	if _, err := io.ReadFull(c, b[:4]); err != nil {
		return "", err
	}
	cmd, n := b[1], 0
	switch b[3] {
	case 1:
		n = 4
	case 4:
		n = 16
	case 3:
		if _, err := io.ReadFull(c, b[:1]); err != nil {
			return "", err
		}
		n = int(b[0])
	default:
		return "", errors.New("bad address type")
	}
	kind := b[3]
	return finishSocks(c, b, n, kind, cmd, up)
}

func finishSocks(c net.Conn, b []byte, n int, kind, cmd byte, up bool) (string, error) {
	if _, err := io.ReadFull(c, b[:n+2]); err != nil {
		return "", err
	}
	host := string(b[:n])
	if kind != 3 {
		host = net.IP(b[:n]).String()
	}
	port := strconv.Itoa(int(binary.BigEndian.Uint16(b[n:])))
	code := byte(0)
	if cmd != 1 {
		code = 7
	} else if !up {
		code = 3 // lets the browser fall back to a direct connection
	}
	c.Write([]byte{5, code, 0, 1, 0, 0, 0, 0, 0, 0})
	if code != 0 {
		return "", errors.New("refused")
	}
	return net.JoinHostPort(host, port), nil
}

// extra rules from ~/.config/duolink/rules.js are inserted at %s, ahead of the defaults
const pac = `function FindProxyForURL(url, host) {
%s
  if (isPlainHostName(host) || host === "127.0.0.1" || host === "[::1]" || dnsDomainIs(host, ".local") || dnsDomainIs(host, ".ts.net") ||
      dnsDomainIs(host, ".localhost") || /^(10\.|127\.|169\.254\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.)[\d.]+$/.test(host)) return "DIRECT";
  return "SOCKS5 127.0.0.1:1090; DIRECT";
}
`

type linkStatus struct {
	Name       string
	Sent, Recv int64
	RTTms      int64
}

func serveStatus(s *session) {
	mux := http.NewServeMux()
	mux.HandleFunc("/proxy.pac", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ns-proxy-autoconfig")
		rules, _ := os.ReadFile(configPath("rules.js"))
		io.WriteString(w, strings.Replace(pac, "%s", strings.TrimSpace(string(rules)), 1))
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		out := []linkStatus{}
		for l := range s.links {
			out = append(out, linkStatus{l.name, l.sentBytes, l.recvBytes, l.minRTT().Milliseconds()})
		}
		s.mu.Unlock()
		json.NewEncoder(w).Encode(out)
	})
	log.Print(http.ListenAndServe(statusAddr, mux))
}
