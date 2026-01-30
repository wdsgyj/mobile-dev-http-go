package okhttp

import (
	"io"
	"sync"
)

type eventBody struct {
	r         io.ReadCloser
	req       *Request
	listener  EventListener
	startOnce sync.Once
	endOnce   sync.Once
	bytes     int64
}

func newEventBody(r io.ReadCloser, req *Request, listener EventListener) io.ReadCloser {
	if r == nil {
		return nil
	}
	if listener == nil {
		listener = NopEventListener
	}
	return &eventBody{r: r, req: req, listener: listener}
}

func (e *eventBody) Read(p []byte) (int, error) {
	e.startOnce.Do(func() {
		e.listener.ResponseBodyStart(e.req)
	})
	n, err := e.r.Read(p)
	if n > 0 {
		e.bytes += int64(n)
	}
	if err == io.EOF {
		e.finish(nil)
	} else if err != nil {
		e.finish(err)
	}
	return n, err
}

func (e *eventBody) Close() error {
	err := e.r.Close()
	e.finish(err)
	return err
}

func (e *eventBody) finish(err error) {
	e.endOnce.Do(func() {
		e.startOnce.Do(func() {
			e.listener.ResponseBodyStart(e.req)
		})
		e.listener.ResponseBodyEnd(e.req, e.bytes, err)
	})
}
