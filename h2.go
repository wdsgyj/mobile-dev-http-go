package okhttp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

type h2Client struct {
	conn      net.Conn
	fr        *http2.Framer
	writeMu   sync.Mutex
	streamsMu sync.Mutex
	streams   map[uint32]*h2Stream
	nextID    uint32
	dec       *hpack.Decoder
	closed    chan struct{}
	closeOnce sync.Once
	pool      *h2Pool
	poolKey   string
}

type h2Stream struct {
	id         uint32
	headerCh   chan struct{}
	headerOnce sync.Once
	headers    Header
	status     int
	headerErr  error
	dataCh     chan []byte
	doneCh     chan struct{}
	doneOnce   sync.Once
	errMu      sync.Mutex
	err        error
}

type h2StreamBody struct {
	stream *h2Stream
	client *h2Client
	buf    []byte
	closed bool
}

func newH2Client(conn net.Conn, pool *h2Pool, key string) (*h2Client, error) {
	c := &h2Client{
		conn:    conn,
		fr:      http2.NewFramer(conn, conn),
		streams: make(map[uint32]*h2Stream),
		nextID:  1,
		dec:     hpack.NewDecoder(4096, nil),
		closed:  make(chan struct{}),
		pool:    pool,
		poolKey: key,
	}
	if _, err := conn.Write([]byte(http2.ClientPreface)); err != nil {
		_ = conn.Close()
		return nil, err
	}
	c.writeMu.Lock()
	if err := c.fr.WriteSettings(
		http2.Setting{ID: http2.SettingEnablePush, Val: 0},
		http2.Setting{ID: http2.SettingInitialWindowSize, Val: 1 << 20},
	); err != nil {
		c.writeMu.Unlock()
		_ = conn.Close()
		return nil, err
	}
	_ = c.fr.WriteWindowUpdate(0, 1<<20)
	c.writeMu.Unlock()

	go c.readLoop()
	return c, nil
}

func (c *h2Client) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

func (c *h2Client) closeWithError(err error) {
	c.closeOnce.Do(func() {
		close(c.closed)
		_ = c.conn.Close()
		c.streamsMu.Lock()
		for _, st := range c.streams {
			st.setError(err)
			st.closeData()
		}
		c.streams = nil
		c.streamsMu.Unlock()
		if c.pool != nil && c.poolKey != "" {
			c.pool.remove(c.poolKey)
		}
	})
}

func (c *h2Client) roundTrip(ctx context.Context, req *Request) (*Response, error) {
	if req == nil {
		return nil, ErrNilRequest
	}
	listener := listenerFrom(req)
	st := c.newStream()

	endStream := req.Body == nil
	req.setFinalProto("HTTP/2.0")
	listener.RequestHeadersStart(req)
	if err := c.writeHeaders(req, st.id, endStream); err != nil {
		c.removeStream(st.id)
		return nil, err
	}
	listener.RequestHeadersEnd(req)
	if req.Body != nil {
		listener.RequestBodyStart(req)
		written, err := c.writeBody(req.Body, st.id)
		listener.RequestBodyEnd(req, written, err)
		if err != nil {
			c.removeStream(st.id)
			return nil, err
		}
	}

	listener.ResponseHeadersStart(req)
	select {
	case <-st.headerCh:
		if st.headerErr != nil {
			c.removeStream(st.id)
			return nil, st.headerErr
		}
	case <-ctx.Done():
		c.cancelStream(st.id)
		c.removeStream(st.id)
		return nil, ctx.Err()
	}

	resp := &Response{
		StatusCode: st.status,
		Status:     httpStatusText(st.status),
		Proto:      "HTTP/2.0",
		Header:     st.headers,
		Request:    req,
	}
	listener.ResponseHeadersEnd(req, resp)
	if cl := resp.HeaderGet("Content-Length"); cl != "" {
		if n, err := strconv.ParseInt(strings.TrimSpace(cl), 10, 64); err == nil {
			resp.ContentLength = n
		}
	} else {
		resp.ContentLength = -1
	}
	resp.Body = newEventBody(&h2StreamBody{stream: st, client: c}, req, listener)
	return resp, nil
}

func (c *h2Client) newStream() *h2Stream {
	c.streamsMu.Lock()
	id := c.nextID
	c.nextID += 2
	st := &h2Stream{
		id:       id,
		headerCh: make(chan struct{}),
		dataCh:   make(chan []byte, 8),
		doneCh:   make(chan struct{}),
	}
	c.streams[id] = st
	c.streamsMu.Unlock()
	return st
}

func (c *h2Client) getStream(id uint32) *h2Stream {
	c.streamsMu.Lock()
	st := c.streams[id]
	c.streamsMu.Unlock()
	return st
}

func (c *h2Client) removeStream(id uint32) {
	c.streamsMu.Lock()
	delete(c.streams, id)
	c.streamsMu.Unlock()
}

func (c *h2Client) cancelStream(id uint32) {
	c.writeMu.Lock()
	_ = c.fr.WriteRSTStream(id, http2.ErrCodeCancel)
	c.writeMu.Unlock()
}

func (c *h2Client) writeHeaders(req *Request, streamID uint32, endStream bool) error {
	var buf bytes.Buffer
	enc := hpack.NewEncoder(&buf)
	scheme := "https"
	if req.URL != nil && req.URL.Scheme != "" {
		scheme = req.URL.Scheme
	}
	path := "/"
	if req.URL != nil {
		if p := req.URL.RequestURI(); p != "" {
			path = p
		}
	}
	authority := req.URL.Host
	if req.Host != "" {
		authority = req.Host
	}
	_ = enc.WriteField(hpack.HeaderField{Name: ":method", Value: req.Method})
	_ = enc.WriteField(hpack.HeaderField{Name: ":scheme", Value: scheme})
	_ = enc.WriteField(hpack.HeaderField{Name: ":path", Value: path})
	_ = enc.WriteField(hpack.HeaderField{Name: ":authority", Value: authority})
	for k, vv := range req.Header {
		name := strings.ToLower(k)
		if name == "host" || strings.HasPrefix(name, ":") {
			continue
		}
		for _, v := range vv {
			_ = enc.WriteField(hpack.HeaderField{Name: name, Value: v})
		}
	}
	c.writeMu.Lock()
	err := c.fr.WriteHeaders(http2.HeadersFrameParam{
		StreamID:      streamID,
		BlockFragment: buf.Bytes(),
		EndHeaders:    true,
		EndStream:     endStream,
	})
	c.writeMu.Unlock()
	return err
}

func (c *h2Client) writeBody(body io.ReadCloser, streamID uint32) (int64, error) {
	defer func() {
		_ = body.Close()
	}()
	buf := make([]byte, 16*1024)
	var written int64
	for {
		n, err := body.Read(buf)
		if n > 0 {
			written += int64(n)
			c.writeMu.Lock()
			werr := c.fr.WriteData(streamID, false, buf[:n])
			c.writeMu.Unlock()
			if werr != nil {
				return written, werr
			}
		}
		if err == io.EOF {
			c.writeMu.Lock()
			werr := c.fr.WriteData(streamID, true, nil)
			c.writeMu.Unlock()
			return written, werr
		}
		if err != nil {
			return written, err
		}
	}
}

func (c *h2Client) readLoop() {
	for {
		f, err := c.fr.ReadFrame()
		if err != nil {
			c.closeWithError(err)
			return
		}
		switch f := f.(type) {
		case *http2.HeadersFrame:
			c.handleHeadersFrame(f)
		case *http2.DataFrame:
			c.handleDataFrame(f)
		case *http2.SettingsFrame:
			if !f.IsAck() {
				c.writeMu.Lock()
				_ = c.fr.WriteSettingsAck()
				c.writeMu.Unlock()
			}
		case *http2.RSTStreamFrame:
			st := c.getStream(f.StreamID)
			if st != nil {
				st.setError(errors.New("stream reset"))
				st.closeData()
				c.removeStream(f.StreamID)
			}
		case *http2.GoAwayFrame:
			c.closeWithError(errors.New("server goaway"))
			return
		case *http2.PingFrame:
			if !f.IsAck() {
				c.writeMu.Lock()
				_ = c.fr.WritePing(true, f.Data)
				c.writeMu.Unlock()
			}
		case *http2.WindowUpdateFrame:
			// ignore
		}
	}
}

func (c *h2Client) handleHeadersFrame(f *http2.HeadersFrame) {
	st := c.getStream(f.StreamID)
	if st == nil {
		return
	}
	block := append([]byte(nil), f.HeaderBlockFragment()...)
	for !f.HeadersEnded() {
		cf, err := c.fr.ReadFrame()
		if err != nil {
			st.setError(err)
			st.closeData()
			c.removeStream(f.StreamID)
			return
		}
		cont, ok := cf.(*http2.ContinuationFrame)
		if !ok || cont.StreamID != f.StreamID {
			st.setError(errors.New("unexpected frame"))
			st.closeData()
			c.removeStream(f.StreamID)
			return
		}
		block = append(block, cont.HeaderBlockFragment()...)
		if cont.HeadersEnded() {
			break
		}
	}

	headers, status, err := c.decodeHeaderBlock(block)
	if err != nil {
		st.setError(err)
		st.closeData()
		c.removeStream(f.StreamID)
		return
	}
	if st.headers == nil {
		st.setHeaders(headers, status)
	}
	if f.StreamEnded() {
		st.closeData()
		c.removeStream(f.StreamID)
	}
}

func (c *h2Client) handleDataFrame(f *http2.DataFrame) {
	st := c.getStream(f.StreamID)
	if st == nil {
		return
	}
	if len(f.Data()) > 0 {
		data := append([]byte(nil), f.Data()...)
		select {
		case st.dataCh <- data:
		case <-st.doneCh:
		}
		c.writeMu.Lock()
		_ = c.fr.WriteWindowUpdate(f.StreamID, uint32(len(data)))
		_ = c.fr.WriteWindowUpdate(0, uint32(len(data)))
		c.writeMu.Unlock()
	}
	if f.StreamEnded() {
		st.closeData()
		c.removeStream(f.StreamID)
	}
}

func (c *h2Client) decodeHeaderBlock(block []byte) (Header, int, error) {
	headers := NewHeader()
	status := 0
	c.dec.SetEmitFunc(func(hf hpack.HeaderField) {
		if hf.Name == ":status" {
			if v, err := strconv.Atoi(hf.Value); err == nil {
				status = v
			}
			return
		}
		headers.Add(canonicalHeaderKey(hf.Name), hf.Value)
	})
	if _, err := c.dec.Write(block); err != nil {
		return nil, 0, err
	}
	if status == 0 {
		return nil, 0, errors.New("missing status")
	}
	return headers, status, nil
}

func (s *h2Stream) setHeaders(headers Header, status int) {
	s.headerOnce.Do(func() {
		s.headers = headers
		s.status = status
		close(s.headerCh)
	})
}

func (s *h2Stream) setError(err error) {
	s.errMu.Lock()
	if s.err == nil && err != nil {
		s.err = err
	}
	s.errMu.Unlock()
	s.headerOnce.Do(func() {
		s.headerErr = err
		close(s.headerCh)
	})
}

func (s *h2Stream) closeData() {
	s.doneOnce.Do(func() {
		close(s.doneCh)
		close(s.dataCh)
	})
}

func (s *h2Stream) error() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.err
}

func (b *h2StreamBody) Read(p []byte) (int, error) {
	if b.closed {
		return 0, io.EOF
	}
	for len(b.buf) == 0 {
		chunk, ok := <-b.stream.dataCh
		if !ok {
			if err := b.stream.error(); err != nil {
				return 0, err
			}
			return 0, io.EOF
		}
		b.buf = chunk
	}
	n := copy(p, b.buf)
	b.buf = b.buf[n:]
	return n, nil
}

func (b *h2StreamBody) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	if b.stream != nil && b.client != nil {
		select {
		case <-b.stream.doneCh:
		default:
			b.client.cancelStream(b.stream.id)
			b.client.removeStream(b.stream.id)
		}
	}
	return nil
}

func httpStatusText(code int) string {
	return strconv.Itoa(code) + " " + statusText(code)
}

func statusText(code int) string {
	switch code {
	case 200:
		return "OK"
	case 204:
		return "No Content"
	case 301:
		return "Moved Permanently"
	case 302:
		return "Found"
	case 303:
		return "See Other"
	case 304:
		return "Not Modified"
	case 400:
		return "Bad Request"
	case 401:
		return "Unauthorized"
	case 403:
		return "Forbidden"
	case 404:
		return "Not Found"
	case 500:
		return "Internal Server Error"
	case 502:
		return "Bad Gateway"
	case 503:
		return "Service Unavailable"
	case 504:
		return "Gateway Timeout"
	default:
		return ""
	}
}

func h2PoolKey(useTLS bool, addr string, proxyURL *url.URL) string {
	if useTLS {
		if proxyURL != nil {
			return "h2://proxy=" + proxyURL.Host + "|" + addr
		}
		return "h2://" + addr
	}
	if proxyURL != nil {
		return "h2c://proxy=" + proxyURL.Host + "|" + addr
	}
	return "h2c://" + addr
}
