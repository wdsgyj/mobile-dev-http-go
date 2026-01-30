package okhttp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/url"
	"strings"
)

var ErrCannotReplayBody = errors.New("request body cannot be replayed")

// Request represents an HTTP request.
type Request struct {
	Method         string
	URL            *url.URL
	Header         Header
	Body           io.ReadCloser
	GetBody        func() (io.ReadCloser, error)
	ContentLength  int64
	Host           string
	Context        context.Context
	autoDecompress bool
	eventListener  EventListener
	finalProto     string
}

func NewRequest(method, rawurl string, body []byte) (*Request, error) {
	u, err := url.Parse(rawurl)
	if err != nil {
		return nil, err
	}
	req := &Request{
		Method:        method,
		URL:           u,
		Header:        NewHeader(),
		ContentLength: -1,
		Context:       context.Background(),
	}
	if body != nil {
		bcopy := append([]byte(nil), body...)
		req.Body = io.NopCloser(bytes.NewReader(bcopy))
		req.ContentLength = int64(len(bcopy))
		req.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bcopy)), nil
		}
	}
	return req, nil
}

func NewRequestReader(method, rawurl string, body io.Reader) (*Request, error) {
	u, err := url.Parse(rawurl)
	if err != nil {
		return nil, err
	}
	req := &Request{
		Method:        method,
		URL:           u,
		Header:        NewHeader(),
		ContentLength: -1,
		Context:       context.Background(),
	}
	if body != nil {
		if rc, ok := body.(io.ReadCloser); ok {
			req.Body = rc
		} else {
			req.Body = io.NopCloser(body)
		}
	}
	return req, nil
}

func (r *Request) WithContext(ctx context.Context) *Request {
	if r == nil {
		return nil
	}
	clone := r.Clone()
	clone.Context = ctx
	return clone
}

func (r *Request) Clone() *Request {
	if r == nil {
		return nil
	}
	clone := *r
	clone.Header = cloneHeader(r.Header)
	return &clone
}

// FinalProto returns the negotiated response protocol, e.g. "HTTP/1.1" or "HTTP/2.0".
func (r *Request) FinalProto() string {
	if r == nil {
		return ""
	}
	return r.finalProto
}

// IsHTTP2 reports whether the final protocol is HTTP/2.
func (r *Request) IsHTTP2() bool {
	if r == nil {
		return false
	}
	return strings.HasPrefix(r.finalProto, "HTTP/2")
}

func (r *Request) setFinalProto(proto string) {
	if r == nil {
		return
	}
	r.finalProto = proto
}

func (r *Request) Replay() (*Request, error) {
	if r == nil {
		return nil, ErrNilRequest
	}
	clone := r.Clone()
	if r.Body == nil {
		clone.Body = nil
		return clone, nil
	}
	if r.GetBody == nil {
		return nil, ErrCannotReplayBody
	}
	body, err := r.GetBody()
	if err != nil {
		return nil, err
	}
	clone.Body = body
	return clone, nil
}
