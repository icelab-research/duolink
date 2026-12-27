package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"time"
)

const pacURL = "http://" + statusAddr + "/proxy.pac"

// enabledServices returns every enabled macOS network service (including VPNs like Tailscale,
// which can otherwise override the global scutil --proxy setting).
func enabledServices() []string {
	out, err := networksetup("-listallnetworkservices")
	if err != nil {
		return []string{"Wi-Fi", "iPhone USB", "Tailscale"}
	}
	var svcs []string
	for line := range strings.Lines(out) {
		s := strings.TrimSpace(line)
		if s == "" || strings.HasPrefix(s, "An asterisk") || strings.HasPrefix(s, "*") {
			continue
		}
		svcs = append(svcs, s)
	}
	return svcs
}

func networksetup(args ...string) (string, error) {
	out, err := exec.Command("/usr/sbin/networksetup", args...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("networksetup %s: %s", args[0], out)
	}
	return string(out), nil
}

type savedProxy struct {
	URL     string
	Enabled bool
}

// turnOn points macOS at the merged connection and remembers the previous proxy settings for off.
func turnOn() error {
	links, err := getStatus()
	if err != nil || len(links) == 0 {
		return errors.New("no links are up, so nothing was changed; try: duolink status")
	}
	saved := map[string]savedProxy{}
	for _, svc := range enabledServices() {
		out, err := networksetup("-getautoproxyurl", svc)
		if err != nil {
			continue
		}
		if strings.Contains(out, pacURL) {
			continue
		}
		var p savedProxy
		for line := range strings.Lines(out) {
			if v, ok := strings.CutPrefix(line, "URL: "); ok && strings.TrimSpace(v) != "(null)" {
				p.URL = strings.TrimSpace(v)
			}
			if strings.HasPrefix(line, "Enabled: Yes") {
				p.Enabled = true
			}
		}
		saved[svc] = p
	}
	if len(saved) > 0 {
		b, _ := json.Marshal(saved)
		if err := os.WriteFile(configPath("previous-proxy.json"), b, 0o600); err != nil {
			return err
		}
	}
	for svc := range saved {
		if _, err := networksetup("-setautoproxyurl", svc, pacURL); err != nil {
			return errors.Join(err, turnOff())
		}
	}
	fmt.Println("merging is on; start uploads after this point. Undo with: duolink off")
	return nil
}

func turnOff() error {
	b, err := os.ReadFile(configPath("previous-proxy.json"))
	if os.IsNotExist(err) {
		fmt.Println("merging is already off")
		return nil
	} else if err != nil {
		return err
	}
	saved := map[string]savedProxy{}
	if err := json.Unmarshal(b, &saved); err != nil {
		return err
	}
	for svc, p := range saved {
		state := "off"
		if p.URL != "" {
			if _, err := networksetup("-setautoproxyurl", svc, p.URL); err != nil {
				return err
			}
			if p.Enabled {
				state = "on"
			}
		}
		if _, err := networksetup("-setautoproxystate", svc, state); err != nil {
			return err
		}
	}
	fmt.Println("merging is off; previous network settings restored")
	return os.Remove(configPath("previous-proxy.json"))
}

func getStatus() ([]linkStatus, error) {
	c := http.Client{Timeout: 3 * time.Second}
	r, err := c.Get("http://" + statusAddr + "/status")
	if err != nil {
		return nil, err
	}
	defer r.Body.Close()
	var out []linkStatus
	return out, json.NewDecoder(r.Body).Decode(&out)
}

func printStatus() error {
	a, err := getStatus()
	if err != nil {
		return errors.New("the duolink background service is not running")
	}
	time.Sleep(2 * time.Second)
	b, err := getStatus()
	if err != nil {
		return err
	}
	state := "off"
	if _, err := os.Stat(configPath("previous-proxy.json")); err == nil {
		state = "on"
	}
	fmt.Printf("system traffic through duolink: %s, mode: %s\n", state, mode())
	for _, name := range []string{"wifi", "phone"} {
		var n int
		var up, down int64
		for _, l := range b {
			if l.Name == name {
				n++
				up += l.Sent
				down += l.Recv
			}
		}
		for _, l := range a {
			if l.Name == name {
				up -= l.Sent
				down -= l.Recv
			}
		}
		if n == 0 {
			fmt.Printf("%-6s not connected\n", name)
			continue
		}
		fmt.Printf("%-6s %d links, up %.1f Mbps, down %.1f Mbps\n", name, n, float64(max(up, 0))*4/1e6, float64(max(down, 0))*4/1e6)
	}
	return nil
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) { clear(p); return len(p), nil }

// bench times one upload through the merged link; the clock stops at the server's reply, not when buffers fill.
func bench() error {
	proxy, _ := url.Parse("socks5h://" + socksAddr)
	c := http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxy), DialContext: (&net.Dialer{Timeout: 5 * time.Second}).DialContext}}
	for _, mb := range []int64{2, 10, 40} {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		req, _ := http.NewRequestWithContext(ctx, "POST", "https://speed.cloudflare.com/__up", io.LimitReader(zeros{}, mb*1e6))
		req.ContentLength = mb * 1e6
		start := time.Now()
		r, err := c.Do(req)
		if err != nil {
			cancel()
			return err
		}
		io.Copy(io.Discard, r.Body)
		r.Body.Close()
		cancel()
		took := time.Since(start).Seconds()
		if r.StatusCode != 200 {
			return fmt.Errorf("speed test replied %s", r.Status)
		}
		fmt.Printf("%d MB upload: %.1f Mbps\n", mb, float64(mb)*8/took)
		if took > 8 {
			break
		}
	}
	return nil
}
