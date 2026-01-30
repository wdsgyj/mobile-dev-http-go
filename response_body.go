package okhttp

import (
	"io"
)

type responseBody struct {
	r      io.ReadCloser
	pc     *pooledConn
	pool   *connPool
	keep   bool
	done   bool
	closed bool
}

func (b *responseBody) Read(p []byte) (int, error) {
	if b.r == nil {
		return 0, io.EOF
	}
	n, err := b.r.Read(p)
	if err == io.EOF {
		b.done = true
	}
	return n, err
}

func (b *responseBody) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	if b.r != nil {
		_ = b.r.Close()
	}
	if b.pc == nil {
		return nil
	}
	if b.keep && b.done {
		b.pc.br.Reset(b.pc.conn)
		b.pc.bw.Reset(b.pc.conn)
		b.pool.put(b.pc)
		return nil
	}
	_ = b.pc.conn.Close()
	return nil
}
