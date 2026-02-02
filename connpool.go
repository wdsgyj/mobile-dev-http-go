package okhttp

import (
	"bufio"
	"errors"
	"net"
	"sync"
	"time"
)

type pooledConn struct {
	conn     net.Conn
	br       *bufio.Reader
	bw       *bufio.Writer
	key      string
	lastUsed time.Time
	proto    string
	route    Route
}

type connPool struct {
	mu              sync.Mutex
	conns           map[string][]*pooledConn
	maxIdle         int
	maxIdlePerHost  int
	idleConnTimeout time.Duration
	idleTotal       int
}

func newConnPool(cfg ConnPoolConfig) *connPool {
	return &connPool{
		conns:           make(map[string][]*pooledConn),
		maxIdle:         cfg.MaxIdleConns,
		maxIdlePerHost:  cfg.MaxIdleConnsPerHost,
		idleConnTimeout: cfg.IdleConnTimeout,
	}
}

func (p *connPool) get(key string, routes []Route) *pooledConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	list := p.conns[key]
	if len(list) == 0 {
		return nil
	}
	now := time.Now()
	newList := list[:0]
	var selected *pooledConn
	for i := len(list) - 1; i >= 0; i-- {
		pc := list[i]
		if p.idleConnTimeout > 0 && now.Sub(pc.lastUsed) > p.idleConnTimeout {
			_ = pc.conn.Close()
			p.idleTotal--
			continue
		}
		if !isPooledConnHealthy(pc) {
			_ = pc.conn.Close()
			p.idleTotal--
			continue
		}
		if selected == nil && routeAllowed(routes, pc.route) {
			selected = pc
			p.idleTotal--
			continue
		}
		newList = append(newList, pc)
	}
	if len(newList) == 0 {
		delete(p.conns, key)
	} else {
		p.conns[key] = newList
	}
	return selected
}

func (p *connPool) put(pc *pooledConn) {
	if pc == nil || pc.conn == nil {
		return
	}
	pc.lastUsed = time.Now()

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.maxIdle == 0 {
		_ = pc.conn.Close()
		return
	}
	list := p.conns[pc.key]
	if p.maxIdlePerHost > 0 && len(list) >= p.maxIdlePerHost {
		_ = pc.conn.Close()
		return
	}
	if p.maxIdle > 0 && p.idleTotal >= p.maxIdle {
		_ = pc.conn.Close()
		return
	}
	p.conns[pc.key] = append(list, pc)
	p.idleTotal++
}

func (p *connPool) closeIdle() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for key, list := range p.conns {
		for _, pc := range list {
			_ = pc.conn.Close()
		}
		delete(p.conns, key)
	}
	p.idleTotal = 0
}

func isPooledConnHealthy(pc *pooledConn) bool {
	if pc == nil || pc.conn == nil {
		return false
	}
	if pc.br == nil {
		pc.br = bufio.NewReader(pc.conn)
	}
	_ = pc.conn.SetReadDeadline(time.Now())
	_, err := pc.br.Peek(1)
	_ = pc.conn.SetReadDeadline(time.Time{})
	if err == nil {
		// Unexpected data available; treat as not reusable.
		return false
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	return false
}

func routeAllowed(routes []Route, route Route) bool {
	if len(routes) == 0 {
		return true
	}
	for _, r := range routes {
		if sameRoute(r, route) {
			return true
		}
	}
	return false
}

func sameRoute(a, b Route) bool {
	if a.SocketAddr != b.SocketAddr {
		return false
	}
	if !sameProxyURL(a.ProxyURL, b.ProxyURL) {
		return false
	}
	return true
}
