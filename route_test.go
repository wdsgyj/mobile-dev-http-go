package okhttp

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type orderedResolver struct {
	addrs []net.IPAddr
}

func (r orderedResolver) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
	return append([]net.IPAddr(nil), r.addrs...), nil
}

type connectRecorder struct {
	mu    sync.Mutex
	addrs []string
}

func (r *connectRecorder) reset() {
	r.mu.Lock()
	r.addrs = nil
	r.mu.Unlock()
}

func (r *connectRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.addrs))
	copy(out, r.addrs)
	return out
}

type connectListener struct {
	nopEventListener
	rec *connectRecorder
}

func (l *connectListener) ConnectStart(req *Request, network, addr string) {
	if l.rec == nil {
		return
	}
	l.rec.mu.Lock()
	l.rec.addrs = append(l.rec.addrs, addr)
	l.rec.mu.Unlock()
}

func TestRouteDatabasePostpone(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	u := mustParseURL(t, srv.URL)
	_, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split host: %v", err)
	}

	rec := &connectRecorder{}
	client := NewClient(Options{
		Resolver: orderedResolver{addrs: []net.IPAddr{
			{IP: net.ParseIP("127.0.0.2")},
			{IP: net.ParseIP("127.0.0.1")},
		}},
		ConnPool: ConnPoolConfig{DialTimeout: 200 * time.Millisecond},
		EventListenerFactory: func(req *Request) EventListener {
			return &connectListener{rec: rec}
		},
	})

	rec.reset()
	req1, _ := NewRequest("GET", "http://example.test:"+port, nil)
	req1.Header.Set("Connection", "close")
	resp1, err := client.Do(req1)
	if err != nil {
		t.Fatalf("first get: %v", err)
	}
	_, _ = ioReadAllAndClose(resp1.Body)
	addrs1 := rec.snapshot()
	if len(addrs1) < 2 {
		t.Fatalf("connect attempts: got %v want >=2", addrs1)
	}
	if addrs1[0] != net.JoinHostPort("127.0.0.2", port) {
		t.Fatalf("first addr: got %s", addrs1[0])
	}

	rec.reset()
	req2, _ := NewRequest("GET", "http://example.test:"+port, nil)
	req2.Header.Set("Connection", "close")
	resp2, err := client.Do(req2)
	if err != nil {
		t.Fatalf("second get: %v", err)
	}
	_, _ = ioReadAllAndClose(resp2.Body)
	addrs2 := rec.snapshot()
	if len(addrs2) != 1 {
		t.Fatalf("connect attempts: got %v want 1", addrs2)
	}
	if addrs2[0] != net.JoinHostPort("127.0.0.1", port) {
		t.Fatalf("second addr: got %s", addrs2[0])
	}
}

func TestConnectionPoolRouteReuse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	u := mustParseURL(t, srv.URL)
	_, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split host: %v", err)
	}

	rec := &connectRecorder{}
	client := NewClient(Options{
		Resolver: orderedResolver{addrs: []net.IPAddr{
			{IP: net.ParseIP("127.0.0.2")},
			{IP: net.ParseIP("127.0.0.1")},
		}},
		ConnPool: ConnPoolConfig{DialTimeout: 200 * time.Millisecond},
		EventListenerFactory: func(req *Request) EventListener {
			return &connectListener{rec: rec}
		},
	})

	rec.reset()
	req1, _ := NewRequest("GET", "http://example.test:"+port, nil)
	resp1, err := client.Do(req1)
	if err != nil {
		t.Fatalf("first get: %v", err)
	}
	_, _ = ioReadAllAndClose(resp1.Body)
	addrs1 := rec.snapshot()
	if len(addrs1) < 2 {
		t.Fatalf("connect attempts: got %v want >=2", addrs1)
	}

	rec.reset()
	req2, _ := NewRequest("GET", "http://example.test:"+port, nil)
	resp2, err := client.Do(req2)
	if err != nil {
		t.Fatalf("second get: %v", err)
	}
	_, _ = ioReadAllAndClose(resp2.Body)
	addrs2 := rec.snapshot()
	if len(addrs2) != 0 {
		t.Fatalf("connect attempts: got %v want 0", addrs2)
	}
}

func TestHTTP2Coalescing(t *testing.T) {
	cert, ca := mustSelfSignedCert(t, []string{"example.test", "alt.test"})
	var accepts int32
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	cl := &countingListener{Listener: ln, accepts: &accepts}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	srv.Listener = cl
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h2", "http/1.1"},
	}
	srv.StartTLS()
	defer srv.Close()

	u := mustParseURL(t, srv.URL)
	_, port, _ := net.SplitHostPort(u.Host)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	client := NewClient(Options{
		Resolver: orderedResolver{addrs: []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}}},
		TLSConfig: &tls.Config{
			RootCAs: pool,
		},
	})

	resp1, err := client.Get("https://example.test:" + port + "/")
	if err != nil {
		t.Fatalf("h2 get: %v", err)
	}
	_, _ = ioReadAllAndClose(resp1.Body)
	resp2, err := client.Get("https://alt.test:" + port + "/")
	if err != nil {
		t.Fatalf("h2 get2: %v", err)
	}
	_, _ = ioReadAllAndClose(resp2.Body)

	if got := atomic.LoadInt32(&accepts); got != 1 {
		t.Fatalf("accepts: got %d want 1", got)
	}
}

type countingListener struct {
	net.Listener
	accepts *int32
}

func (c *countingListener) Accept() (net.Conn, error) {
	conn, err := c.Listener.Accept()
	if err == nil && c.accepts != nil {
		atomic.AddInt32(c.accepts, 1)
	}
	return conn, err
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	return u
}

func ioReadAllAndClose(rc io.ReadCloser) ([]byte, error) {
	if rc == nil {
		return nil, nil
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

func mustSelfSignedCert(t *testing.T, hosts []string) (tls.Certificate, *x509.Certificate) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		t.Fatalf("serial: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     hosts,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("cert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	tlsCert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	return tlsCert, cert
}
