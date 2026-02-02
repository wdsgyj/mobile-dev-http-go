package okhttp

import (
	"net"
	"sync"
)

type h2Pool struct {
	mu    sync.Mutex
	conns []*h2Client
}

func newH2Pool() *h2Pool {
	return &h2Pool{}
}

func (p *h2Pool) add(hc *h2Client) {
	if hc == nil {
		return
	}
	p.mu.Lock()
	p.conns = append(p.conns, hc)
	p.mu.Unlock()
}

func (p *h2Pool) remove(hc *h2Client) {
	if hc == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, c := range p.conns {
		if c == hc {
			p.conns = append(p.conns[:i], p.conns[i+1:]...)
			break
		}
	}
}

func (p *h2Pool) getEligible(c *Client, addr Address, routes []Route) *h2Client {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	conns := append([]*h2Client(nil), p.conns...)
	p.mu.Unlock()
	for _, hc := range conns {
		if hc == nil || hc.isClosed() {
			continue
		}
		if hc.isEligible(c, addr, routes) {
			return hc
		}
	}
	return nil
}

func (p *h2Pool) closeAll() {
	if p == nil {
		return
	}
	p.mu.Lock()
	conns := append([]*h2Client(nil), p.conns...)
	p.conns = nil
	p.mu.Unlock()
	for _, hc := range conns {
		if hc != nil {
			hc.closeWithError(net.ErrClosed)
		}
	}
}
