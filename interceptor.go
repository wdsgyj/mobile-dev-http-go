package okhttp

import "context"

type Next func(ctx context.Context, req *Request) (*Response, error)

type Interceptor func(ctx context.Context, req *Request, next Next) (*Response, error)

func chain(interceptors []Interceptor, final Next) Next {
	if len(interceptors) == 0 {
		return final
	}
	h := final
	for i := len(interceptors) - 1; i >= 0; i-- {
		cur := interceptors[i]
		next := h
		h = func(ctx context.Context, req *Request) (*Response, error) {
			return cur(ctx, req, next)
		}
	}
	return h
}
