package okhttp

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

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
	winMu     sync.Mutex
	winCond   *sync.Cond
	connSend  int32
	initSend  int32
	maxFrame  int
	closed    chan struct{}
	closeOnce sync.Once
	pool      *h2Pool
	addr      Address
	route     Route
	tlsState  *tls.ConnectionState
	useTLS    bool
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
	sendWindow int32
}

type h2StreamBody struct {
	stream *h2Stream
	client *h2Client
	buf    []byte
	closed bool
}

func newH2Client(conn net.Conn, pool *h2Pool, route Route, state *tls.ConnectionState, useTLS bool) (*h2Client, error) {
	c := &h2Client{
		conn:     conn,
		fr:       http2.NewFramer(conn, conn),
		streams:  make(map[uint32]*h2Stream),
		nextID:   1,
		dec:      hpack.NewDecoder(4096, nil),
		closed:   make(chan struct{}),
		pool:     pool,
		addr:     route.Addr,
		route:    route,
		tlsState: state,
		useTLS:   useTLS,
		connSend: 65535,
		initSend: 65535,
		maxFrame: 16384,
	}
	c.winCond = sync.NewCond(&c.winMu)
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
		c.winMu.Lock()
		if c.winCond != nil {
			c.winCond.Broadcast()
		}
		c.winMu.Unlock()
		c.streamsMu.Lock()
		for _, st := range c.streams {
			st.setError(err)
			st.closeData()
		}
		c.streams = nil
		c.streamsMu.Unlock()
		if c.pool != nil {
			c.pool.remove(c)
		}
	})
}

func (c *h2Client) isEligible(client *Client, addr Address, routes []Route) bool {
	if c == nil {
		return false
	}
	if c.useTLS != (addr.Scheme == "https") {
		return false
	}
	if !sameProxyURL(c.route.ProxyURL, addr.ProxyURL) {
		return false
	}
	// No coalescing for h2c or proxied connections.
	if !c.useTLS || c.route.ProxyURL != nil {
		return addr.Host == c.addr.Host && addr.Port == c.addr.Port
	}
	if addr.Host == c.addr.Host && addr.Port == c.addr.Port {
		return true
	}
	if !routeIPMatches(routes, c.route.IP) {
		return false
	}
	if c.tlsState == nil || client == nil {
		return false
	}
	if err := client.verifyCoalesced(addr.Host, c.tlsState); err != nil {
		return false
	}
	return true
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
	sentAt := time.Now()
	if err := c.writeHeaders(req, st.id, endStream); err != nil {
		c.removeStream(st.id)
		return nil, err
	}
	listener.RequestHeadersEnd(req)
	if req.Body != nil {
		listener.RequestBodyStart(req)
		written, err := c.writeBody(ctx, req.Body, st)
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
		SentAt:     sentAt,
		ReceivedAt: time.Now(),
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
	c.winMu.Lock()
	initWin := c.initSend
	c.winMu.Unlock()
	c.streamsMu.Lock()
	id := c.nextID
	c.nextID += 2
	st := &h2Stream{
		id:         id,
		headerCh:   make(chan struct{}),
		dataCh:     make(chan []byte, 8),
		doneCh:     make(chan struct{}),
		sendWindow: initWin,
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

func (c *h2Client) writeBody(ctx context.Context, body io.ReadCloser, st *h2Stream) (int64, error) {
	defer func() {
		_ = body.Close()
	}()
	if st == nil {
		return 0, errors.New("nil stream")
	}
	buf := make([]byte, 32*1024)
	var written int64
	for {
		n, err := body.Read(buf)
		if n > 0 {
			data := buf[:n]
			for len(data) > 0 {
				chunk, werr := c.takeSendWindow(ctx, st, len(data))
				if werr != nil {
					return written, werr
				}
				part := data[:chunk]
				c.writeMu.Lock()
				werr = c.fr.WriteData(st.id, false, part)
				c.writeMu.Unlock()
				if werr != nil {
					return written, werr
				}
				written += int64(len(part))
				data = data[len(part):]
			}
		}
		if err == io.EOF {
			c.writeMu.Lock()
			werr := c.fr.WriteData(st.id, true, nil)
			c.writeMu.Unlock()
			return written, werr
		}
		if err != nil {
			return written, err
		}
	}
}

func (c *h2Client) takeSendWindow(ctx context.Context, st *h2Stream, want int) (int, error) {
	for {
		if ctx != nil {
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			default:
			}
		}
		c.winMu.Lock()
		for c.connSend <= 0 || st.sendWindow <= 0 {
			c.winCond.Wait()
			if ctx != nil {
				select {
				case <-ctx.Done():
					c.winMu.Unlock()
					return 0, ctx.Err()
				default:
				}
			}
		}
		max := want
		if c.maxFrame > 0 && max > c.maxFrame {
			max = c.maxFrame
		}
		if max > int(c.connSend) {
			max = int(c.connSend)
		}
		if max > int(st.sendWindow) {
			max = int(st.sendWindow)
		}
		if max > 0 {
			c.connSend -= int32(max)
			st.sendWindow -= int32(max)
			c.winMu.Unlock()
			return max, nil
		}
		c.winMu.Unlock()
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
			c.handleSettingsFrame(f)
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
			c.handleWindowUpdateFrame(f)
		}
	}
}

func (c *h2Client) handleSettingsFrame(f *http2.SettingsFrame) {
	if f == nil {
		return
	}
	if f.IsAck() {
		return
	}
	var delta int32
	var maxFrame int
	f.ForeachSetting(func(s http2.Setting) error {
		switch s.ID {
		case http2.SettingInitialWindowSize:
			if s.Val > 2147483647 {
				s.Val = 2147483647
			}
			c.winMu.Lock()
			newVal := int32(s.Val)
			delta = newVal - c.initSend
			c.initSend = newVal
			c.winMu.Unlock()
		case http2.SettingMaxFrameSize:
			if s.Val >= 16384 && s.Val <= 16777215 {
				maxFrame = int(s.Val)
			}
		}
		return nil
	})
	if delta != 0 {
		c.streamsMu.Lock()
		streams := make([]*h2Stream, 0, len(c.streams))
		for _, st := range c.streams {
			streams = append(streams, st)
		}
		c.streamsMu.Unlock()
		c.winMu.Lock()
		for _, st := range streams {
			st.sendWindow += delta
		}
		c.winCond.Broadcast()
		c.winMu.Unlock()
	}
	if maxFrame > 0 {
		c.winMu.Lock()
		c.maxFrame = maxFrame
		c.winMu.Unlock()
	}
	c.writeMu.Lock()
	_ = c.fr.WriteSettingsAck()
	c.writeMu.Unlock()
}

func (c *h2Client) handleWindowUpdateFrame(f *http2.WindowUpdateFrame) {
	if f == nil {
		return
	}
	inc := int32(f.Increment)
	if inc <= 0 {
		return
	}
	if f.StreamID == 0 {
		c.winMu.Lock()
		c.connSend += inc
		if c.connSend < 0 {
			c.connSend = 0
		}
		c.winCond.Broadcast()
		c.winMu.Unlock()
		return
	}
	st := c.getStream(f.StreamID)
	if st == nil {
		return
	}
	c.winMu.Lock()
	st.sendWindow += inc
	if st.sendWindow < 0 {
		st.sendWindow = 0
	}
	c.winCond.Broadcast()
	c.winMu.Unlock()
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

func routeIPMatches(routes []Route, ip net.IP) bool {
	if ip == nil {
		return false
	}
	for _, r := range routes {
		if r.IP == nil {
			continue
		}
		if ip.Equal(r.IP) {
			return true
		}
	}
	return false
}
