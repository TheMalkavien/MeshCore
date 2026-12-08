package main

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHostAllowed(t *testing.T) {
	local := newAccessPolicy("8080", false, nil)
	lan := newAccessPolicy("8080", true, nil)
	named := newAccessPolicy("8080", false, []string{"MyPC.local", "192.168.1.20"})

	cases := []struct {
		name   string
		policy *accessPolicy
		host   string
		want   bool
	}{
		{"loopback v4", local, "127.0.0.1:8080", true},
		{"localhost", local, "localhost:8080", true},
		{"localhost, case", local, "LocalHost:8080", true},
		{"loopback v6", local, "[::1]:8080", true},
		{"wrong port", local, "127.0.0.1:9090", false},
		{"missing port means 80", local, "127.0.0.1", false},
		{"empty", local, "", false},
		{"rebinding name", local, "attacker.example:8080", false},
		{"rebinding name that looks local", local, "127.0.0.1.attacker.example:8080", false},
		{"lan address without --lan", local, "192.168.1.20:8080", false},
		{"lan address with --lan", lan, "192.168.1.20:8080", true},
		{"loopback with --lan", lan, "127.0.0.1:8080", true},
		{"dns name with --lan", lan, "attacker.example:8080", false},
		{"--allow-host name", named, "mypc.local:8080", true},
		{"--addr address", named, "192.168.1.20:8080", true},
		{"other address, no --lan", named, "192.168.1.21:8080", false},
		{"garbage", local, "[::1:8080", false},
	}
	for _, c := range cases {
		if got := c.policy.hostAllowed(c.host); got != c.want {
			t.Errorf("%s: hostAllowed(%q) = %v, want %v", c.name, c.host, got, c.want)
		}
	}
}

func TestOriginAllowed(t *testing.T) {
	local := newAccessPolicy("8080", false, nil)
	lan := newAccessPolicy("8080", true, nil)

	cases := []struct {
		name   string
		policy *accessPolicy
		host   string
		origin string
		want   bool
	}{
		{"same origin, loopback", local, "127.0.0.1:8080", "http://127.0.0.1:8080", true},
		{"same origin, localhost", local, "localhost:8080", "http://localhost:8080", true},
		{"same origin, case", local, "localhost:8080", "HTTP://LOCALHOST:8080", true},
		{"same origin, lan", lan, "192.168.1.20:8080", "http://192.168.1.20:8080", true},
		{"no origin (non-browser client)", local, "127.0.0.1:8080", "", false},
		{"foreign site", local, "127.0.0.1:8080", "https://evil.example", false},
		{"foreign site, same port", local, "127.0.0.1:8080", "http://evil.example:8080", false},
		{"other local service", local, "127.0.0.1:8080", "http://127.0.0.1:3000", false},
		{"localhost vs 127.0.0.1", local, "127.0.0.1:8080", "http://localhost:8080", false},
		{"opaque origin", local, "127.0.0.1:8080", "null", false},
		{"file origin", local, "127.0.0.1:8080", "file://", false},
		{"extension origin", local, "127.0.0.1:8080", "chrome-extension://abcdef", false},
		{"rebinding: origin matches a foreign host", local, "evil.example:8080", "http://evil.example:8080", false},
		{"lan page, bridge without --lan", local, "192.168.1.20:8080", "http://192.168.1.20:8080", false},
		{"lan: foreign site", lan, "192.168.1.20:8080", "http://evil.example", false},
	}
	for _, c := range cases {
		r := httptest.NewRequest(http.MethodGet, "/tcp?host=192.168.4.1&port=5000", nil)
		r.Host = c.host
		if c.origin != "" {
			r.Header.Set("Origin", c.origin)
		}
		if got := c.policy.originAllowed(r); got != c.want {
			t.Errorf("%s: originAllowed(host=%q, origin=%q) = %v, want %v", c.name, c.host, c.origin, got, c.want)
		}
	}
}

func TestValidDialPort(t *testing.T) {
	for port, want := range map[string]bool{
		"5000": true, "1": true, "65535": true,
		"0": false, "65536": false, "-1": false, "": false, "80a": false, "http": false,
	} {
		if got := validDialPort(port); got != want {
			t.Errorf("validDialPort(%q) = %v, want %v", port, got, want)
		}
	}
}

// startBridge serves the real handler chain on a loopback port and returns the
// port together with a fake "companion" TCP listener the bridge can dial.
func startBridge(t *testing.T) (bridgeAddr string, companion net.Listener) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	policy := newAccessPolicy(port, false, nil)
	mux := http.NewServeMux()
	mux.HandleFunc("/tcp", policy.handleTCP)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "page") })
	srv := &http.Server{Handler: policy.guardHost(mux), ReadHeaderTimeout: 5 * time.Second}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	companion, err = net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen companion: %v", err)
	}
	t.Cleanup(func() { companion.Close() })
	return ln.Addr().String(), companion
}

// handshake sends a raw WebSocket upgrade request and returns the status line.
func handshake(t *testing.T, bridgeAddr, host, origin, query string) (status string, conn net.Conn, br *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", bridgeAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial bridge: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	req := "GET /tcp?" + query + " HTTP/1.1\r\n" +
		"Host: " + host + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
	if origin != "" {
		req += "Origin: " + origin + "\r\n"
	}
	req += "\r\n"
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write handshake: %v", err)
	}
	br = bufio.NewReader(conn)
	line, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("read status: %v", err)
	}
	return strings.TrimSpace(line), conn, br
}

func TestBridgeRefusesForeignOrigin(t *testing.T) {
	bridgeAddr, companion := startBridge(t)
	_, cport, _ := net.SplitHostPort(companion.Addr().String())
	query := "host=127.0.0.1&port=" + cport

	// The fake companion must never be dialled for a refused handshake.
	dialled := make(chan struct{}, 4)
	go func() {
		for {
			c, err := companion.Accept()
			if err != nil {
				return
			}
			dialled <- struct{}{}
			c.Close()
		}
	}()

	for _, c := range []struct{ name, host, origin string }{
		{"foreign site", bridgeAddr, "https://evil.example"},
		{"no origin", bridgeAddr, ""},
		{"other local port", bridgeAddr, "http://127.0.0.1:1"},
		{"dns rebinding", "evil.example:" + strings.Split(bridgeAddr, ":")[1], "http://evil.example:" + strings.Split(bridgeAddr, ":")[1]},
	} {
		status, _, _ := handshake(t, bridgeAddr, c.host, c.origin, query)
		if !strings.Contains(status, "403") {
			t.Errorf("%s: status %q, want 403", c.name, status)
		}
	}
	select {
	case <-dialled:
		t.Fatalf("the bridge dialled the companion for a refused handshake")
	case <-time.After(300 * time.Millisecond):
	}

	// Same origin: upgraded, and the companion is dialled.
	status, _, br := handshake(t, bridgeAddr, bridgeAddr, "http://"+bridgeAddr, query)
	if !strings.Contains(status, "101") {
		t.Fatalf("same origin: status %q, want 101", status)
	}
	select {
	case <-dialled:
	case <-time.After(3 * time.Second):
		t.Fatalf("same origin: companion never dialled")
	}
	// Skip the response headers, then expect the "ready" text frame.
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read headers: %v", err)
		}
		if line == "\r\n" {
			break
		}
	}
	hdr := make([]byte, 2)
	if _, err := br.Read(hdr[:1]); err != nil {
		t.Fatalf("read frame: %v", err)
	}
	if _, err := br.Read(hdr[1:]); err != nil {
		t.Fatalf("read frame: %v", err)
	}
	payload := make([]byte, int(hdr[1]&0x7f))
	for n := 0; n < len(payload); {
		m, err := br.Read(payload[n:])
		if err != nil {
			t.Fatalf("read payload: %v", err)
		}
		n += m
	}
	if hdr[0] != 0x80|opText || string(payload) != "ready" {
		t.Fatalf("first frame = %#x %q, want text \"ready\"", hdr[0], payload)
	}
}

func TestBridgeHidesDialError(t *testing.T) {
	bridgeAddr, companion := startBridge(t)
	_, cport, _ := net.SplitHostPort(companion.Addr().String())
	companion.Close() // nothing listens there any more: the dial is refused

	status, _, br := handshake(t, bridgeAddr, bridgeAddr, "http://"+bridgeAddr, "host=127.0.0.1&port="+cport)
	if !strings.Contains(status, "101") {
		t.Fatalf("status %q, want 101", status)
	}
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read headers: %v", err)
		}
		if line == "\r\n" {
			break
		}
	}
	hdr := make([]byte, 2)
	for n := 0; n < 2; {
		m, err := br.Read(hdr[n:])
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		n += m
	}
	payload := make([]byte, int(hdr[1]&0x7f))
	for n := 0; n < len(payload); {
		m, err := br.Read(payload[n:])
		if err != nil {
			t.Fatalf("read payload: %v", err)
		}
		n += m
	}
	got := string(payload)
	if got != dialErrorText {
		t.Fatalf("error frame = %q, want the generic %q", got, dialErrorText)
	}
	for _, leak := range []string{"refused", "127.0.0.1", cport, "dial", "timeout"} {
		if strings.Contains(got, leak) {
			t.Errorf("error frame leaks %q: %q", leak, got)
		}
	}
}

func TestBridgeRefusesForeignHostOnStaticFiles(t *testing.T) {
	bridgeAddr, _ := startBridge(t)
	for host, want := range map[string]int{
		bridgeAddr:            http.StatusOK,
		"evil.example":        http.StatusForbidden,
		"evil.example:8080":   http.StatusForbidden,
		"192.168.1.20" + ":1": http.StatusForbidden,
	} {
		req, _ := http.NewRequest(http.MethodGet, "http://"+bridgeAddr+"/", nil)
		req.Host = host
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET with Host %q: %v", host, err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("GET with Host %q: status %d, want %d", host, resp.StatusCode, want)
		}
	}
}
