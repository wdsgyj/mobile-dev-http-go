package okhttp

// Authenticator generates authenticated follow-up requests.
type Authenticator interface {
	Authenticate(req *Request, resp *Response) (*Request, error)
}
