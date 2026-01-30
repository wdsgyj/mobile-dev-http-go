package okhttp

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/url"
	"time"
)

type Client struct {
	interceptors []Interceptor
	retry        RetryConfig
	redirect     RedirectConfig
	cache        Cache
	timeout      time.Duration
	tlsConfig    *tls.Config
	pool         *connPool
	cfg          ConnPoolConfig
	proxyURL     *url.URL
	proxyErr     error
	h2pool       *h2Pool
	enableH2C    bool
	resolver     DNSResolver
	userAgent    string
}

var ErrNilRequest = errors.New("nil request")

func (c *Client) Do(req *Request) (*Response, error) {
	if req == nil {
		return nil, ErrNilRequest
	}
	if c.proxyErr != nil {
		return nil, c.proxyErr
	}
	ctx := req.Context
	if ctx == nil {
		ctx = context.Background()
		req = req.WithContext(ctx)
	}
	if _, ok := ctx.Deadline(); !ok && c.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
		req = req.WithContext(ctx)
	}
	if req.Header == nil {
		req.Header = NewHeader()
	}
	if req.Header.Get("User-Agent") == "" && c.userAgent != "" {
		req.Header.Set("User-Agent", c.userAgent)
	}
	if req.Header.Get("Accept-Encoding") == "" {
		req.Header.Set("Accept-Encoding", defaultAcceptEncoding)
		req.autoDecompress = true
	} else {
		req.autoDecompress = false
	}

	interceptors := make([]Interceptor, 0, len(c.interceptors)+2)
	interceptors = append(interceptors, c.interceptors...)
	interceptors = append(interceptors, c.retryRedirectInterceptor())
	if c.cache != nil {
		interceptors = append(interceptors, cacheInterceptor(c.cache))
	}

	final := func(ctx context.Context, r *Request) (*Response, error) {
		return c.roundTrip(ctx, r)
	}
	return chain(interceptors, final)(ctx, req)
}

func (c *Client) Get(url string) (*Response, error) {
	req, err := NewRequest("GET", url, nil)
	if err != nil {
		return nil, err
	}
	return c.Do(req)
}

func (c *Client) Post(url, contentType string, body []byte) (*Response, error) {
	req, err := NewRequest("POST", url, body)
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	return c.Do(req)
}

func (c *Client) PostStream(url, contentType string, body io.Reader) (*Response, error) {
	req, err := NewRequestReader("POST", url, body)
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	return c.Do(req)
}

func (c *Client) CloseIdleConnections() {
	if c.pool != nil {
		c.pool.closeIdle()
	}
	if c.h2pool != nil {
		c.h2pool.closeAll()
	}
}
