package okhttp

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"strings"
	"time"
)

type RetryConfig struct {
	Disable       bool
	MaxRetries    int
	Backoff       func(attempt int) time.Duration
	RetryOnStatus func(code int) bool
	RetryOnError  func(err error) bool
	RetryMethods  map[string]bool
}

func (r RetryConfig) withDefaults() RetryConfig {
	out := r
	if out.MaxRetries == 0 {
		out.MaxRetries = 2
	}
	if out.Backoff == nil {
		out.Backoff = func(attempt int) time.Duration {
			if attempt < 0 {
				attempt = 0
			}
			base := 100 * time.Millisecond
			wait := base << attempt
			if wait > 2*time.Second {
				return 2 * time.Second
			}
			return wait
		}
	}
	if out.RetryOnStatus == nil {
		out.RetryOnStatus = func(code int) bool {
			switch code {
			case 502, 503, 504:
				return true
			default:
				return false
			}
		}
	}
	if out.RetryOnError == nil {
		out.RetryOnError = func(err error) bool {
			if err == nil {
				return false
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return false
			}
			var ne net.Error
			if errors.As(err, &ne) {
				return true
			}
			return true
		}
	}
	if out.RetryMethods == nil {
		out.RetryMethods = map[string]bool{
			"GET":     true,
			"HEAD":    true,
			"OPTIONS": true,
			"TRACE":   true,
			"PUT":     true,
			"DELETE":  true,
		}
	}
	return out
}

type RedirectConfig struct {
	Disable      bool
	MaxRedirects int
	Check        func(req *Request, via []*Request) error
}

func (r RedirectConfig) withDefaults() RedirectConfig {
	out := r
	if out.MaxRedirects == 0 {
		out.MaxRedirects = 10
	}
	return out
}

func (c *Client) retryRedirectInterceptor() Interceptor {
	return func(ctx context.Context, req *Request, next Next) (*Response, error) {
		if req == nil {
			return nil, ErrNilRequest
		}
		attempts := 0
		redirects := 0
		followUps := 0
		var via []*Request
		curReq := req
		for {
			resp, err := next(ctx, curReq)
			if err != nil {
				if c.retry.Disable || attempts >= c.retry.MaxRetries || !c.retry.RetryOnError(err) || !isRetryableMethod(curReq.Method, c.retry.RetryMethods) {
					return nil, err
				}
				replay, rerr := curReq.Replay()
				if rerr != nil {
					return nil, err
				}
				attempts++
				sleepWithContext(ctx, c.retry.Backoff(attempts-1))
				curReq = replay
				continue
			}

			if resp.StatusCode == 401 && c.authenticator != nil {
				if followUps >= c.maxFollowUps {
					return resp, nil
				}
				newReq, aerr := c.authenticator.Authenticate(curReq, resp)
				if aerr != nil {
					return nil, aerr
				}
				if newReq != nil {
					followUps++
					drainAndClose(resp.Body)
					curReq = newReq
					continue
				}
			}
			if resp.StatusCode == 407 && c.proxyAuthenticator != nil {
				if followUps >= c.maxFollowUps {
					return resp, nil
				}
				newReq, aerr := c.proxyAuthenticator.Authenticate(curReq, resp)
				if aerr != nil {
					return nil, aerr
				}
				if newReq != nil {
					followUps++
					drainAndClose(resp.Body)
					curReq = newReq
					continue
				}
			}

			if shouldFollowRedirect(resp, c.redirect) {
				loc := resp.HeaderGet("Location")
				if loc == "" {
					return resp, nil
				}
				newReq, nerr := makeRedirectRequest(curReq, resp, loc)
				if nerr != nil {
					return resp, nil
				}
				redirects++
				followUps++
				if followUps > c.maxFollowUps {
					return resp, nil
				}
				if redirects > c.redirect.MaxRedirects {
					return resp, nil
				}
				if c.redirect.Check != nil {
					if err := c.redirect.Check(newReq, via); err != nil {
						return resp, err
					}
				}
				via = append(via, newReq)
				curReq = newReq
				continue
			}

			if !c.retry.Disable && attempts < c.retry.MaxRetries && c.retry.RetryOnStatus(resp.StatusCode) && isRetryableMethod(curReq.Method, c.retry.RetryMethods) {
				replay, rerr := curReq.Replay()
				if rerr != nil {
					return resp, nil
				}
				attempts++
				sleepWithContext(ctx, c.retry.Backoff(attempts-1))
				curReq = replay
				continue
			}

			return resp, nil
		}
	}
}

func shouldFollowRedirect(resp *Response, cfg RedirectConfig) bool {
	if cfg.Disable || resp == nil {
		return false
	}
	switch resp.StatusCode {
	case 301, 302, 303, 307, 308:
		return true
	default:
		return false
	}
}

func makeRedirectRequest(prev *Request, resp *Response, location string) (*Request, error) {
	if prev == nil || resp == nil {
		return nil, ErrNilRequest
	}
	locURL, err := url.Parse(location)
	if err != nil {
		return nil, err
	}
	newURL := prev.URL.ResolveReference(locURL)
	newReq, err := prev.Replay()
	if err != nil {
		return nil, err
	}
	newReq.URL = newURL

	changeToGet := resp.StatusCode == 303 || ((resp.StatusCode == 301 || resp.StatusCode == 302) && !isGetOrHead(prev.Method))
	if changeToGet {
		newReq.Method = "GET"
		newReq.Body = nil
		newReq.GetBody = nil
		newReq.ContentLength = 0
		newReq.Header.Del("Content-Length")
		newReq.Header.Del("Content-Type")
	}

	if !sameHost(prev.URL, newURL) {
		newReq.Header.Del("Authorization")
	}
	return newReq, nil
}

func isRetryableMethod(method string, set map[string]bool) bool {
	if len(set) == 0 {
		return false
	}
	return set[strings.ToUpper(method)]
}

func isGetOrHead(method string) bool {
	m := strings.ToUpper(method)
	return m == "GET" || m == "HEAD"
}

func sameHost(a, b *url.URL) bool {
	if a == nil || b == nil {
		return false
	}
	return strings.EqualFold(hostOnly(a.Host), hostOnly(b.Host)) && portOnly(a.Host) == portOnly(b.Host)
}

func hostOnly(hostport string) string {
	if hostport == "" {
		return ""
	}
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		return h
	}
	return hostport
}

func portOnly(hostport string) string {
	if hostport == "" {
		return ""
	}
	_, p, err := net.SplitHostPort(hostport)
	if err != nil {
		return ""
	}
	return p
}

func sleepWithContext(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func drainAndClose(rc io.ReadCloser) {
	if rc == nil {
		return
	}
	_, _ = io.Copy(io.Discard, rc)
	_ = rc.Close()
}
