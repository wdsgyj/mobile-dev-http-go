package okhttp

import (
	"context"
	"io"
	"net/url"
)

type Request struct {
	Method  string
	URL     *url.URL
	Header  Header
	Body    []byte
	Host    string
	Context context.Context
}

func NewRequest(method, rawurl string, body []byte) (*Request, error) {
	u, err := url.Parse(rawurl)
	if err != nil {
		return nil, err
	}
	return &Request{
		Method:  method,
		URL:     u,
		Header:  NewHeader(),
		Body:    body,
		Context: context.Background(),
	}, nil
}

func NewRequestReader(method, rawurl string, body io.Reader) (*Request, error) {
	var b []byte
	if body != nil {
		var err error
		b, err = io.ReadAll(body)
		if err != nil {
			return nil, err
		}
	}
	return NewRequest(method, rawurl, b)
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
