package okhttp

import "sync"

type h2Pool struct {
	mu    sync.Mutex
	conns map[string]*h2Client
}

func newH2Pool() *h2Pool {
	return &h2Pool{conns: make(map[string]*h2Client)}
}

func (p *h2Pool) get(key string) *h2Client {
	p.mu.Lock()
	defer p.mu.Unlock()
	hc := p.conns[key]
	if hc == nil {
		return nil
	}
	if hc.isClosed() {
		delete(p.conns, key)
		return nil
	}
	return hc
}

func (p *h2Pool) put(key string, hc *h2Client) {
	if hc == nil {
		return
	}
	p.mu.Lock()
	p.conns[key] = hc
	p.mu.Unlock()
}

func (p *h2Pool) remove(key string) {
	p.mu.Lock()
	delete(p.conns, key)
	p.mu.Unlock()
}

func (p *h2Pool) closeAll() {
	p.mu.Lock()
	for _, hc := range p.conns {
		hc.closeWithError(nil)
	}
	p.conns = make(map[string]*h2Client)
	p.mu.Unlock()
}
