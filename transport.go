package okhttp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"time"
)

func (c *Client) roundTrip(ctx context.Context, req *Request) (*Response, error) {
	if req == nil {
		return nil, ErrNilRequest
	}
	if req.URL == nil {
		return nil, errors.New("nil url")
	}

	proxyURL, err := c.proxyFor(req)
	if err != nil {
		return nil, err
	}

	addr, useTLS, hostHeader, absoluteForm, err := requestAddress(req, proxyURL)
	if err != nil {
		return nil, err
	}
	if req.Header == nil {
		req.Header = NewHeader()
	}
	if proxyURL != nil && !useTLS {
		if auth := proxyAuthorization(proxyURL); auth != "" && req.Header.Get("Proxy-Authorization") == "" {
			req.Header.Set("Proxy-Authorization", auth)
		}
	}

	if useTLS {
		h2key := h2PoolKey(true, addr, proxyURL)
		if hc := c.h2pool.get(h2key); hc != nil {
			return hc.roundTrip(ctx, req)
		}
	} else if c.enableH2C && proxyURL == nil {
		h2key := h2PoolKey(false, addr, proxyURL)
		if hc := c.h2pool.get(h2key); hc != nil {
			return hc.roundTrip(ctx, req)
		}
		conn, _, err := c.dialConn(ctx, addr, false, proxyURL, req)
		if err != nil {
			return nil, err
		}
		hc, err := newH2Client(conn, c.h2pool, h2key)
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		c.h2pool.put(h2key, hc)
		return hc.roundTrip(ctx, req)
	}

	key := poolKey(useTLS, addr, proxyURL)
	pc := c.pool.get(key)
	if pc == nil {
		conn, proto, err := c.dialConn(ctx, addr, useTLS, proxyURL, req)
		if err != nil {
			return nil, err
		}
		if useTLS && proto == "h2" {
			h2key := h2PoolKey(true, addr, proxyURL)
			hc, err := newH2Client(conn, c.h2pool, h2key)
			if err != nil {
				_ = conn.Close()
				return nil, err
			}
			c.h2pool.put(h2key, hc)
			return hc.roundTrip(ctx, req)
		}
		pc = newPooledConn(conn, proto)
		pc.key = key
	}

	resp, err := c.writeRead(ctx, pc, req, hostHeader, absoluteForm)
	if err != nil {
		_ = pc.conn.Close()
		return nil, err
	}
	return resp, nil
}

func (c *Client) dialConn(ctx context.Context, addr string, useTLS bool, proxyURL *url.URL, req *Request) (net.Conn, string, error) {
	dialer := &net.Dialer{
		Timeout:   c.cfg.DialTimeout,
		KeepAlive: c.cfg.KeepAlive,
	}
	var conn net.Conn
	var err error
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, "", err
	}
	listener := listenerFrom(req)
	if isIPLiteral(host) {
		network := "tcp"
		addr := net.JoinHostPort(host, port)
		listener.ConnectStart(req, network, addr)
		conn, err = dialer.DialContext(ctx, network, addr)
		listener.ConnectEnd(req, network, addr, err)
	} else {
		ips, err := c.lookupIPAddr(ctx, req, host)
		if err != nil {
			return nil, "", err
		}
		var lastErr error
		for _, ip := range ips {
			network := "tcp"
			addr := net.JoinHostPort(ip.IP.String(), port)
			listener.ConnectStart(req, network, addr)
			conn, err = dialer.DialContext(ctx, network, addr)
			listener.ConnectEnd(req, network, addr, err)
			if err == nil {
				break
			}
			lastErr = err
		}
		if conn == nil {
			if lastErr == nil {
				lastErr = errors.New("dns lookup returned no addresses")
			}
			return nil, "", lastErr
		}
	}
	if err != nil {
		return nil, "", err
	}

	if proxyURL != nil && useTLS {
		if err := connectProxy(ctx, conn, req, proxyURL); err != nil {
			_ = conn.Close()
			return nil, "", err
		}
	}

	proto := ""
	if useTLS {
		var tconn net.Conn
		serverName := hostOnly(addr)
		if proxyURL != nil && req != nil && req.URL != nil {
			serverName = hostOnly(req.URL.Host)
		}
		tconn, proto, err = c.wrapTLS(ctx, conn, serverName, req)
		if err != nil {
			_ = conn.Close()
			return nil, "", err
		}
		conn = tconn
	}

	return conn, proto, nil
}

func newPooledConn(conn net.Conn, proto string) *pooledConn {
	pc := &pooledConn{conn: conn, proto: proto}
	pc.br = bufio.NewReader(conn)
	pc.bw = bufio.NewWriter(conn)
	return pc
}

func (c *Client) wrapTLS(ctx context.Context, conn net.Conn, serverName string, req *Request) (net.Conn, string, error) {
	host := serverName
	cfg := &tls.Config{}
	if c.tlsConfig != nil {
		cfg = c.tlsConfig.Clone()
	}
	if cfg.ServerName == "" {
		cfg.ServerName = host
	}
	if len(cfg.NextProtos) == 0 {
		cfg.NextProtos = []string{"h2", "http/1.1"}
	} else if !containsProto(cfg.NextProtos, "h2") {
		cfg.NextProtos = append([]string{"h2", "http/1.1"}, cfg.NextProtos...)
	}
	listener := listenerFrom(req)
	listener.SecureConnectStart(req)
	tlsConn := tls.Client(conn, cfg)
	deadline := deadlineFromContext(ctx, c.cfg.TLSHandshakeTimeout)
	if !deadline.IsZero() {
		_ = tlsConn.SetDeadline(deadline)
	}
	if err := tlsConn.Handshake(); err != nil {
		listener.SecureConnectEnd(req, nil, err)
		return nil, "", err
	}
	_ = tlsConn.SetDeadline(time.Time{})
	state := tlsConn.ConnectionState()
	listener.SecureConnectEnd(req, &state, nil)
	return tlsConn, state.NegotiatedProtocol, nil
}

func (c *Client) writeRead(ctx context.Context, pc *pooledConn, req *Request, hostHeader string, absoluteForm bool) (*Response, error) {
	deadline := deadlineFromContext(ctx, c.timeout)
	if !deadline.IsZero() {
		_ = pc.conn.SetDeadline(deadline)
	}

	listener := listenerFrom(req)
	req.setFinalProto("HTTP/1.1")
	if err := writeRequest(pc.bw, req, hostHeader, absoluteForm, listener); err != nil {
		return nil, err
	}
	if err := pc.bw.Flush(); err != nil {
		return nil, err
	}

	resp, keep, bodyReader, err := readResponse(pc.br, req, listener)
	if err != nil {
		return nil, err
	}
	resp.Body = newEventBody(bodyReader, req, listener)
	resp.Body = &responseBody{
		r:    resp.Body,
		pc:   pc,
		pool: c.pool,
		keep: keep,
	}
	_ = pc.conn.SetDeadline(time.Time{})
	return resp, nil
}

func writeRequest(w *bufio.Writer, req *Request, hostHeader string, absoluteForm bool, listener EventListener) error {
	path := req.URL.RequestURI()
	if path == "" {
		path = "/"
	}
	if absoluteForm {
		path = req.URL.String()
	}
	listener.RequestHeadersStart(req)
	if _, err := fmt.Fprintf(w, "%s %s HTTP/1.1\r\n", req.Method, path); err != nil {
		return err
	}
	if req.Header == nil {
		req.Header = NewHeader()
	}
	if hostHeader != "" {
		if req.Host != "" {
			req.Header.Set("Host", req.Host)
		} else {
			req.Header.Set("Host", hostHeader)
		}
	}
	if req.Body != nil {
		if req.ContentLength >= 0 {
			if req.Header.Get("Content-Length") == "" {
				req.Header.Set("Content-Length", strconv.FormatInt(req.ContentLength, 10))
			}
		} else {
			req.Header.Set("Transfer-Encoding", "chunked")
		}
	}
	if req.Header.Get("Connection") == "" {
		req.Header.Set("Connection", "keep-alive")
	}
	for k, vv := range req.Header {
		for _, v := range vv {
			if _, err := fmt.Fprintf(w, "%s: %s\r\n", k, v); err != nil {
				return err
			}
		}
	}
	if _, err := w.WriteString("\r\n"); err != nil {
		return err
	}
	listener.RequestHeadersEnd(req)
	if req.Body != nil {
		listener.RequestBodyStart(req)
		var written int64
		defer func() {
			_ = req.Body.Close()
		}()
		if req.ContentLength >= 0 {
			n, err := io.CopyN(w, req.Body, req.ContentLength)
			written = n
			listener.RequestBodyEnd(req, written, err)
			return err
		}
		buf := make([]byte, 16*1024)
		for {
			n, err := req.Body.Read(buf)
			if n > 0 {
				written += int64(n)
				if _, werr := fmt.Fprintf(w, "%x\r\n", n); werr != nil {
					listener.RequestBodyEnd(req, written, werr)
					return werr
				}
				if _, werr := w.Write(buf[:n]); werr != nil {
					listener.RequestBodyEnd(req, written, werr)
					return werr
				}
				if _, werr := w.WriteString("\r\n"); werr != nil {
					listener.RequestBodyEnd(req, written, werr)
					return werr
				}
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				listener.RequestBodyEnd(req, written, err)
				return err
			}
		}
		if _, err := w.WriteString("0\r\n\r\n"); err != nil {
			listener.RequestBodyEnd(req, written, err)
			return err
		}
		listener.RequestBodyEnd(req, written, nil)
	}
	return nil
}

func readResponse(r *bufio.Reader, req *Request, listener EventListener) (*Response, bool, io.ReadCloser, error) {
	tp := textproto.NewReader(r)
	listener.ResponseHeadersStart(req)
	statusLine, err := tp.ReadLine()
	if err != nil {
		return nil, false, nil, err
	}
	proto, code, statusText, err := parseStatusLine(statusLine)
	if err != nil {
		return nil, false, nil, err
	}
	mh, err := tp.ReadMIMEHeader()
	if err != nil {
		return nil, false, nil, err
	}
	headers := make(Header, len(mh))
	for k, v := range mh {
		vv := make([]string, len(v))
		copy(vv, v)
		headers[canonicalHeaderKey(k)] = vv
	}

	bodyReader, keep, contentLen, err := readResponseBody(r, req, headers, proto, code)
	if err != nil {
		return nil, false, nil, err
	}

	resp := &Response{
		StatusCode:    code,
		Status:        strings.TrimSpace(fmt.Sprintf("%d %s", code, statusText)),
		Proto:         proto,
		Header:        headers,
		ContentLength: contentLen,
		Request:       req,
	}
	listener.ResponseHeadersEnd(req, resp)
	return resp, keep, bodyReader, nil
}

func parseStatusLine(line string) (string, int, string, error) {
	parts := strings.SplitN(line, " ", 3)
	if len(parts) < 2 {
		return "", 0, "", errors.New("bad status line")
	}
	proto := parts[0]
	code, err := strconv.Atoi(parts[1])
	if err != nil {
		return "", 0, "", err
	}
	statusText := ""
	if len(parts) > 2 {
		statusText = parts[2]
	}
	return proto, code, statusText, nil
}

func readResponseBody(r *bufio.Reader, req *Request, headers Header, proto string, code int) (io.ReadCloser, bool, int64, error) {
	if shouldHaveNoBody(req, code) {
		return io.NopCloser(bytes.NewReader(nil)), canKeepAlive(headers, proto, true), 0, nil
	}
	if isChunked(headers) {
		cr := &chunkedReader{r: r}
		return io.NopCloser(cr), canKeepAlive(headers, proto, true), -1, nil
	}
	if cl := headers.Get("Content-Length"); cl != "" {
		n, err := strconv.ParseInt(strings.TrimSpace(cl), 10, 64)
		if err != nil || n < 0 {
			return nil, false, 0, errors.New("invalid content-length")
		}
		lr := &io.LimitedReader{R: r, N: n}
		return io.NopCloser(lr), canKeepAlive(headers, proto, true), n, nil
	}
	return io.NopCloser(r), false, -1, nil
}

func shouldHaveNoBody(req *Request, code int) bool {
	if req != nil && strings.EqualFold(req.Method, "HEAD") {
		return true
	}
	if code >= 100 && code < 200 {
		return true
	}
	switch code {
	case 204, 304:
		return true
	default:
		return false
	}
}

func isChunked(headers Header) bool {
	te := strings.ToLower(headers.Get("Transfer-Encoding"))
	return strings.Contains(te, "chunked")
}

type chunkedReader struct {
	r        *bufio.Reader
	remain   int64
	finished bool
}

func (c *chunkedReader) Read(p []byte) (int, error) {
	if c.finished {
		return 0, io.EOF
	}
	if c.remain == 0 {
		size, err := c.readChunkSize()
		if err != nil {
			return 0, err
		}
		if size == 0 {
			c.finished = true
			return 0, io.EOF
		}
		c.remain = size
	}
	if int64(len(p)) > c.remain {
		p = p[:c.remain]
	}
	n, err := io.ReadFull(c.r, p)
	c.remain -= int64(n)
	if err != nil {
		return n, err
	}
	if c.remain == 0 {
		if _, err := c.r.ReadByte(); err != nil {
			return n, err
		}
		if _, err := c.r.ReadByte(); err != nil {
			return n, err
		}
	}
	return n, nil
}

func (c *chunkedReader) readChunkSize() (int64, error) {
	line, err := c.r.ReadString('\n')
	if err != nil {
		return 0, err
	}
	line = strings.TrimSpace(line)
	if i := strings.IndexByte(line, ';'); i >= 0 {
		line = line[:i]
	}
	sz, err := strconv.ParseInt(line, 16, 64)
	if err != nil {
		return 0, err
	}
	if sz == 0 {
		// consume trailer headers
		tp := textproto.NewReader(c.r)
		_, _ = tp.ReadMIMEHeader()
	}
	return sz, nil
}

func canKeepAlive(headers Header, proto string, bodyRead bool) bool {
	if !bodyRead {
		return false
	}
	conn := strings.ToLower(headers.Get("Connection"))
	if strings.Contains(conn, "close") {
		return false
	}
	if strings.HasPrefix(proto, "HTTP/1.0") {
		return strings.Contains(conn, "keep-alive")
	}
	return true
}

func requestAddress(req *Request, proxyURL *url.URL) (addr string, useTLS bool, hostHeader string, absoluteForm bool, err error) {
	if req.URL == nil {
		return "", false, "", false, errors.New("nil url")
	}
	scheme := strings.ToLower(req.URL.Scheme)
	switch scheme {
	case "http", "":
		useTLS = false
	case "https":
		useTLS = true
	default:
		return "", false, "", false, fmt.Errorf("unsupported scheme: %s", scheme)
	}
	host := req.URL.Host
	if host == "" {
		return "", false, "", false, errors.New("missing host")
	}
	port := ""
	if h, p, e := net.SplitHostPort(host); e == nil {
		host = h
		port = p
	}
	if port == "" {
		if useTLS {
			port = "443"
		} else {
			port = "80"
		}
	}

	if proxyURL != nil {
		proxyHost := proxyURL.Host
		if proxyHost == "" {
			return "", false, "", false, errors.New("proxy missing host")
		}
		if !strings.Contains(proxyHost, ":") {
			proxyHost = net.JoinHostPort(proxyHost, "80")
		}
		addr = proxyHost
		if !useTLS {
			absoluteForm = true
		}
	} else {
		addr = net.JoinHostPort(host, port)
	}

	hostHeader = req.URL.Host
	if req.Host != "" {
		hostHeader = req.Host
	}
	return addr, useTLS, hostHeader, absoluteForm, nil
}

func poolKey(useTLS bool, addr string, proxyURL *url.URL) string {
	prefix := "tcp://"
	if useTLS {
		prefix = "tls://"
	}
	if proxyURL != nil {
		return "proxy://" + proxyURL.Host + "|" + prefix + addr
	}
	return prefix + addr
}

func deadlineFromContext(ctx context.Context, fallback time.Duration) time.Time {
	if ctx == nil {
		if fallback <= 0 {
			return time.Time{}
		}
		return time.Now().Add(fallback)
	}
	if deadline, ok := ctx.Deadline(); ok {
		return deadline
	}
	if fallback <= 0 {
		return time.Time{}
	}
	return time.Now().Add(fallback)
}

func containsProto(list []string, target string) bool {
	for _, v := range list {
		if v == target {
			return true
		}
	}
	return false
}
