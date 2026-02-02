package okhttp

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"compress/gzip"
	"compress/zlib"
	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/zstd"
	"golang.org/x/net/http2"
)

func TestInterceptorOrder(t *testing.T) {
	var mu sync.Mutex
	order := []string{}
	mk := func(label string) Interceptor {
		return func(ctx context.Context, req *Request, next Next) (*Response, error) {
			mu.Lock()
			order = append(order, label+"-pre")
			mu.Unlock()
			resp, err := next(ctx, req)
			mu.Lock()
			order = append(order, label+"-post")
			mu.Unlock()
			return resp, err
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := NewClient(Options{Interceptors: []Interceptor{mk("a"), mk("b")}})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status: %d", resp.StatusCode)
	}

	want := []string{"a-pre", "b-pre", "b-post", "a-post"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("order mismatch: got %v want %v", order, want)
	}
}

func TestRetryOnStatus(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&hits, 1) == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	client := NewClient(Options{})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status: got %d want %d", resp.StatusCode, http.StatusOK)
	}
	if string(body) != "ok" {
		t.Fatalf("body: %q", body)
	}
	if got := atomic.LoadInt32(&hits); got != 2 {
		t.Fatalf("hits: got %d want 2", got)
	}
}

func TestRedirectPostToGet(t *testing.T) {
	var method string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/start":
			w.Header().Set("Location", "/next")
			w.WriteHeader(http.StatusFound)
		case "/next":
			method = r.Method
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(Options{})
	resp, err := client.Post(srv.URL+"/start", "text/plain", []byte("hi"))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status: %d", resp.StatusCode)
	}
	if method != http.MethodGet {
		t.Fatalf("redirect method: got %s want %s", method, http.MethodGet)
	}
}

func TestCacheHit(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Cache-Control", "max-age=60")
		w.Header().Set("ETag", "v1")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("cached"))
	}))
	defer srv.Close()

	cache := NewMemoryCache(10)
	client := NewClient(Options{Cache: cache})

	resp1, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("first get: %v", err)
	}
	body1, _ := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()
	if string(body1) != "cached" {
		t.Fatalf("first body: %q", body1)
	}
	if entry, body, ok := cache.Get(cacheKey(resp1.Request)); !ok || entry == nil {
		if body != nil {
			_ = body.Close()
		}
		t.Fatalf("cache entry missing")
	} else if body != nil {
		_ = body.Close()
	}

	resp2, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("second get: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if string(body2) != "cached" {
		t.Fatalf("cache body: %q", body2)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("hits: got %d want 1", got)
	}
}

func TestCacheRevalidateETag(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") == "v1" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Cache-Control", "max-age=0")
		w.Header().Set("ETag", "v1")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("etag"))
	}))
	defer srv.Close()

	cache := NewMemoryCache(10)
	client := NewClient(Options{Cache: cache})

	resp1, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("first get: %v", err)
	}
	_, _ = io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()

	resp2, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("second get: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if string(body2) != "etag" {
		t.Fatalf("revalidated body: %q", body2)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("hits: got %d want 1", got)
	}
}

func TestCacheVary(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Cache-Control", "max-age=60")
		w.Header().Set("Vary", "Accept-Language")
		lang := r.Header.Get("Accept-Language")
		if lang == "" {
			lang = "none"
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(lang))
	}))
	defer srv.Close()

	cache := NewMemoryCache(10)
	client := NewClient(Options{Cache: cache})

	req1, _ := NewRequest("GET", srv.URL, nil)
	req1.Header.Set("Accept-Language", "en")
	resp1, err := client.Do(req1)
	if err != nil {
		t.Fatalf("first get: %v", err)
	}
	body1, _ := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()
	if string(body1) != "en" {
		t.Fatalf("first body: %q", body1)
	}

	req2, _ := NewRequest("GET", srv.URL, nil)
	req2.Header.Set("Accept-Language", "fr")
	resp2, err := client.Do(req2)
	if err != nil {
		t.Fatalf("second get: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if string(body2) != "fr" {
		t.Fatalf("second body: %q", body2)
	}
	if got := atomic.LoadInt32(&hits); got != 2 {
		t.Fatalf("hits: got %d want 2", got)
	}
}

func TestCacheOnlyIfCached(t *testing.T) {
	cache := NewMemoryCache(10)
	client := NewClient(Options{Cache: cache})

	req, err := NewRequest("GET", "http://example.test/resource", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Cache-Control", "only-if-cached")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if resp.StatusCode != 504 {
		t.Fatalf("status: got %d want 504", resp.StatusCode)
	}
	_ = resp.Body.Close()
}

func TestCacheMaxStale(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Cache-Control", "max-age=0")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("stale"))
	}))
	defer srv.Close()

	cache := NewMemoryCache(10)
	client := NewClient(Options{Cache: cache})

	resp1, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("first get: %v", err)
	}
	_, _ = io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()

	req, _ := NewRequest("GET", srv.URL, nil)
	req.Header.Set("Cache-Control", "max-stale=60")
	resp2, err := client.Do(req)
	if err != nil {
		t.Fatalf("second get: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if string(body2) != "stale" {
		t.Fatalf("body: %q", body2)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("hits: got %d want 1", got)
	}
}

func TestCacheMinFresh(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Cache-Control", "max-age=60")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("fresh"))
	}))
	defer srv.Close()

	cache := NewMemoryCache(10)
	client := NewClient(Options{Cache: cache})

	resp1, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("first get: %v", err)
	}
	_, _ = io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()

	req, _ := NewRequest("GET", srv.URL, nil)
	req.Header.Set("Cache-Control", "min-fresh=120")
	resp2, err := client.Do(req)
	if err != nil {
		t.Fatalf("second get: %v", err)
	}
	_, _ = io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if got := atomic.LoadInt32(&hits); got != 2 {
		t.Fatalf("hits: got %d want 2", got)
	}
}

func TestCacheStaleIfError(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Cache-Control", "max-age=0, stale-if-error=60")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("cached"))
	}))
	defer srv.Close()

	cache := NewMemoryCache(10)
	client := NewClient(Options{Cache: cache})

	resp1, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("first get: %v", err)
	}
	_, _ = io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()

	srv.Close()
	resp2, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("stale-if-error get: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if string(body2) != "cached" {
		t.Fatalf("body: %q", body2)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("hits: got %d want 1", got)
	}
}

func TestDiskCache(t *testing.T) {
	dir := t.TempDir()
	cache, err := NewDiskCache(filepath.Join(dir, "cache"))
	if err != nil {
		t.Fatalf("disk cache: %v", err)
	}
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Cache-Control", "max-age=60")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("disk"))
	}))
	defer srv.Close()

	client := NewClient(Options{Cache: cache})
	resp1, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("first get: %v", err)
	}
	_, _ = io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()

	resp2, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("second get: %v", err)
	}
	body, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if string(body) != "disk" {
		t.Fatalf("disk body: %q", body)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("hits: got %d want 1", got)
	}
}

func TestTLS(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("secure"))
	}))
	defer srv.Close()

	client := NewClient(Options{
		TLSConfig: &tls.Config{InsecureSkipVerify: true},
	})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("tls get: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "secure" {
		t.Fatalf("body: %q", body)
	}
}

func TestCertificatePinner(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("pinned"))
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	host := hostOnly(u.Host)

	certDER := srv.TLS.Certificates[0].Certificate[0]
	cert, err := x509.ParseCertificate(certDER)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	pin := "sha256/" + base64.StdEncoding.EncodeToString(sum[:])
	pinner, err := NewCertificatePinner(map[string][]string{
		host: []string{pin},
	})
	if err != nil {
		t.Fatalf("pinner: %v", err)
	}

	client := NewClient(Options{
		TLSConfig:         &tls.Config{InsecureSkipVerify: true},
		CertificatePinner: pinner,
	})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("pinned get: %v", err)
	}
	_ = resp.Body.Close()

	bad, err := NewCertificatePinner(map[string][]string{
		host: []string{"sha256/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="},
	})
	if err != nil {
		t.Fatalf("bad pinner: %v", err)
	}
	badClient := NewClient(Options{
		TLSConfig:         &tls.Config{InsecureSkipVerify: true},
		CertificatePinner: bad,
	})
	if _, err := badClient.Get(srv.URL); err == nil {
		t.Fatalf("expected pinning error")
	}
}

func TestHostnameVerifier(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	host := hostOnly(u.Host)

	verifier := HostnameVerifierFunc(func(h string, state *tls.ConnectionState) error {
		if h == host {
			return errors.New("blocked")
		}
		return nil
	})

	client := NewClient(Options{
		TLSConfig:        &tls.Config{InsecureSkipVerify: true},
		HostnameVerifier: verifier,
	})
	if _, err := client.Get(srv.URL); err == nil {
		t.Fatalf("expected verifier error")
	}
}

func TestChunked(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Transfer-Encoding", "chunked")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("chunked-body"))
	}))
	defer srv.Close()

	client := NewClient(Options{})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "chunked-body" {
		t.Fatalf("body: %q", body)
	}
}

func TestHeaderCanonicalization(t *testing.T) {
	req, err := NewRequest("GET", "http://example.com", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("x-test", "a")
	if got := req.Header.Get("X-Test"); got != "a" {
		t.Fatalf("header get: %q", got)
	}
}

func TestRedirectDropsAuthOnCrossHost(t *testing.T) {
	var sawAuth string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", target.URL)
		w.WriteHeader(http.StatusFound)
	}))
	defer srv.Close()

	client := NewClient(Options{})
	req, err := NewRequest("GET", srv.URL, nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer token")
	_, _ = client.Do(req)
	if strings.TrimSpace(sawAuth) != "" {
		t.Fatalf("auth header should be dropped")
	}
}

func TestHTTP2(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("h2"))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	client := NewClient(Options{
		TLSConfig: &tls.Config{InsecureSkipVerify: true},
	})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("h2 get: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "h2" {
		t.Fatalf("body: %q", body)
	}
	if !strings.HasPrefix(resp.Proto, "HTTP/2") {
		t.Fatalf("proto: %s", resp.Proto)
	}
}

func TestHTTP2Multiplex(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	client := NewClient(Options{
		TLSConfig: &tls.Config{InsecureSkipVerify: true},
	})

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := client.Get(srv.URL)
			if err != nil {
				errs <- err
				return
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if string(body) != "ok" {
				errs <- errors.New("bad body")
				return
			}
			if !strings.HasPrefix(resp.Proto, "HTTP/2") {
				errs <- errors.New("not h2")
				return
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestH2C(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				h2s := &http2.Server{}
				h2s.ServeConn(c, &http2.ServeConnOpts{
					Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write([]byte("h2c"))
					}),
				})
			}(conn)
		}
	}()

	client := NewClient(Options{EnableH2C: true})
	resp, err := client.Get("http://" + ln.Addr().String() + "/")
	if err != nil {
		t.Fatalf("h2c get: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "h2c" {
		t.Fatalf("body: %q", body)
	}
	if !strings.HasPrefix(resp.Proto, "HTTP/2") {
		t.Fatalf("proto: %s", resp.Proto)
	}
}

type staticResolver struct {
	ip net.IP
}

func (s staticResolver) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
	return []net.IPAddr{{IP: s.ip}}, nil
}

func TestCustomResolver(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(r.Host))
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split host: %v", err)
	}
	_ = host

	client := NewClient(Options{Resolver: staticResolver{ip: net.ParseIP("127.0.0.1")}})
	req, err := NewRequest("GET", "http://example.test:"+port, nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.HasPrefix(string(body), "example.test") {
		t.Fatalf("host mismatch: %q", body)
	}
}

func TestDefaultUserAgent(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("User-Agent")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := NewClient(Options{})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	_ = resp.Body.Close()
	if got != "okhttp-go" {
		t.Fatalf("user-agent: got %q want %q", got, "okhttp-go")
	}
}

func TestAutoDecompressGzip(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			t.Fatalf("missing gzip accept-encoding")
		}
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		gw := gzip.NewWriter(w)
		_, _ = gw.Write([]byte("hello"))
		_ = gw.Close()
	}))
	defer srv.Close()

	client := NewClient(Options{})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "hello" {
		t.Fatalf("body: %q", body)
	}
	if resp.HeaderGet("Content-Encoding") != "" {
		t.Fatalf("content-encoding not stripped")
	}
}

func TestAutoDecompressBrotli(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Accept-Encoding"), "br") {
			t.Fatalf("missing br accept-encoding")
		}
		w.Header().Set("Content-Encoding", "br")
		w.WriteHeader(http.StatusOK)
		bw := brotli.NewWriter(w)
		_, _ = bw.Write([]byte("brdata"))
		_ = bw.Close()
	}))
	defer srv.Close()

	client := NewClient(Options{})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "brdata" {
		t.Fatalf("body: %q", body)
	}
}

func TestAutoDecompressZstd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Accept-Encoding"), "zstd") {
			t.Fatalf("missing zstd accept-encoding")
		}
		w.Header().Set("Content-Encoding", "zstd")
		w.WriteHeader(http.StatusOK)
		zw, err := zstd.NewWriter(w)
		if err != nil {
			t.Fatalf("zstd writer: %v", err)
		}
		_, _ = zw.Write([]byte("zstddata"))
		_ = zw.Close()
	}))
	defer srv.Close()

	client := NewClient(Options{})
	resp, err := client.Get(srv.URL)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "zstddata" {
		t.Fatalf("body: %q", body)
	}
}

func TestRequestCompressionHelpers(t *testing.T) {
	type tc struct {
		name    string
		enc     string
		makeReq func(url string) (*Request, error)
	}
	cases := []tc{
		{"gzip-bytes", "gzip", func(url string) (*Request, error) { return NewRequestGzip("POST", url, []byte("payload")) }},
		{"deflate-bytes", "deflate", func(url string) (*Request, error) { return NewRequestDeflate("POST", url, []byte("payload")) }},
		{"br-bytes", "br", func(url string) (*Request, error) { return NewRequestBrotli("POST", url, []byte("payload")) }},
		{"zstd-bytes", "zstd", func(url string) (*Request, error) { return NewRequestZstd("POST", url, []byte("payload")) }},
		{"gzip-reader", "gzip", func(url string) (*Request, error) {
			return NewRequestReaderGzip("POST", url, strings.NewReader("payload"))
		}},
		{"deflate-reader", "deflate", func(url string) (*Request, error) {
			return NewRequestReaderDeflate("POST", url, strings.NewReader("payload"))
		}},
		{"br-reader", "br", func(url string) (*Request, error) {
			return NewRequestReaderBrotli("POST", url, strings.NewReader("payload"))
		}},
		{"zstd-reader", "zstd", func(url string) (*Request, error) {
			return NewRequestReaderZstd("POST", url, strings.NewReader("payload"))
		}},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var got string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Content-Encoding") != tc.enc {
					t.Fatalf("content-encoding: got %q want %q", r.Header.Get("Content-Encoding"), tc.enc)
				}
				decoded := decodeRequestBody(t, tc.enc, r.Body)
				got = decoded
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			client := NewClient(Options{})
			req, err := tc.makeReq(srv.URL)
			if err != nil {
				t.Fatalf("request: %v", err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("do: %v", err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if got != "payload" {
				t.Fatalf("body: %q", got)
			}
		})
	}
}

func decodeRequestBody(t *testing.T, enc string, body io.ReadCloser) string {
	t.Helper()
	defer body.Close()
	switch enc {
	case "gzip":
		gr, err := gzip.NewReader(body)
		if err != nil {
			t.Fatalf("gzip reader: %v", err)
		}
		defer gr.Close()
		b, _ := io.ReadAll(gr)
		return string(b)
	case "deflate":
		zr, err := zlib.NewReader(body)
		if err != nil {
			t.Fatalf("deflate reader: %v", err)
		}
		defer zr.Close()
		b, _ := io.ReadAll(zr)
		return string(b)
	case "br":
		b, _ := io.ReadAll(brotli.NewReader(body))
		return string(b)
	case "zstd":
		zr, err := zstd.NewReader(body)
		if err != nil {
			t.Fatalf("zstd reader: %v", err)
		}
		defer zr.Close()
		b, _ := io.ReadAll(zr)
		return string(b)
	default:
		b, _ := io.ReadAll(body)
		return string(b)
	}
}
