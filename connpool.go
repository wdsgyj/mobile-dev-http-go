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

func (p *connPool) get(key string) *pooledConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	list := p.conns[key]
	if len(list) == 0 {
		return nil
	}
	now := time.Now()
	for len(list) > 0 {
		idx := len(list) - 1
		pc := list[idx]
		list = list[:idx]
		p.conns[key] = list
		p.idleTotal--
		if p.idleConnTimeout > 0 && now.Sub(pc.lastUsed) > p.idleConnTimeout {
			_ = pc.conn.Close()
			continue
		}
		if !isPooledConnHealthy(pc) {
			_ = pc.conn.Close()
			continue
		}
		return pc
	}
	return nil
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
