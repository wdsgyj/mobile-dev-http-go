package okhttp

import (
	"crypto/tls"
	"net"
)

// EventListener receives network lifecycle events for a single request.
// All methods should be safe for concurrent calls.
type EventListener interface {
	CallStart(req *Request)
	DnsStart(req *Request, host string)
	DnsEnd(req *Request, host string, addrs []net.IPAddr, err error)
	ConnectStart(req *Request, network, addr string)
	ConnectEnd(req *Request, network, addr string, err error)
	SecureConnectStart(req *Request)
	SecureConnectEnd(req *Request, state *tls.ConnectionState, err error)
	RequestHeadersStart(req *Request)
	RequestHeadersEnd(req *Request)
	RequestBodyStart(req *Request)
	RequestBodyEnd(req *Request, bytes int64, err error)
	ResponseHeadersStart(req *Request)
	ResponseHeadersEnd(req *Request, resp *Response)
	ResponseBodyStart(req *Request)
	ResponseBodyEnd(req *Request, bytes int64, err error)
	CallEnd(req *Request, resp *Response)
	CallFailed(req *Request, err error)
}

// EventListenerFactory creates per-request listeners.
type EventListenerFactory func(req *Request) EventListener

var NopEventListener EventListener = nopEventListener{}

func (c *Client) newEventListener(req *Request) EventListener {
	if c != nil && c.eventListenerFactory != nil {
		if l := c.eventListenerFactory(req); l != nil {
			return l
		}
	}
	return NopEventListener
}

func listenerFrom(req *Request) EventListener {
	if req != nil && req.eventListener != nil {
		return req.eventListener
	}
	return NopEventListener
}

type nopEventListener struct{}

func (nopEventListener) CallStart(*Request)                                     {}
func (nopEventListener) DnsStart(*Request, string)                              {}
func (nopEventListener) DnsEnd(*Request, string, []net.IPAddr, error)           {}
func (nopEventListener) ConnectStart(*Request, string, string)                  {}
func (nopEventListener) ConnectEnd(*Request, string, string, error)             {}
func (nopEventListener) SecureConnectStart(*Request)                            {}
func (nopEventListener) SecureConnectEnd(*Request, *tls.ConnectionState, error) {}
func (nopEventListener) RequestHeadersStart(*Request)                           {}
func (nopEventListener) RequestHeadersEnd(*Request)                             {}
func (nopEventListener) RequestBodyStart(*Request)                              {}
func (nopEventListener) RequestBodyEnd(*Request, int64, error)                  {}
func (nopEventListener) ResponseHeadersStart(*Request)                          {}
func (nopEventListener) ResponseHeadersEnd(*Request, *Response)                 {}
func (nopEventListener) ResponseBodyStart(*Request)                             {}
func (nopEventListener) ResponseBodyEnd(*Request, int64, error)                 {}
func (nopEventListener) CallEnd(*Request, *Response)                            {}
func (nopEventListener) CallFailed(*Request, error)                             {}
