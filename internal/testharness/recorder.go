package testharness

import (
	"google.golang.org/protobuf/proto"
)

// Recorded is one request as the server received it.
type Recorded struct {
	// Method is the full gRPC method name, for example
	// "/rocia.v1.DocumentService/PutDoc".
	Method string
	// Message is a deep copy of the request message. An Upload records each
	// message of its stream separately, in order.
	Message proto.Message
	// Authorization is the authorization header the call carried, or ""
	// when it carried none.
	Authorization string
}

// recorder holds the request log and the call counters. It is guarded by
// state.mu.
type recorder struct {
	requests []Recorded
	calls    map[string]int
	inFlight map[string]int
	peak     map[string]int
}

// record appends a deep copy of msg to the request log.
func (st *state) record(method, auth string, msg proto.Message) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.rec.requests = append(st.rec.requests, Recorded{Method: method, Message: proto.Clone(msg), Authorization: auth})
}

// enterCall counts one call of method as started and in flight; the
// returned function marks it finished.
func (st *state) enterCall(method string) (done func()) {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.rec.calls[method]++
	st.rec.inFlight[method]++
	if n := st.rec.inFlight[method]; n > st.rec.peak[method] {
		st.rec.peak[method] = n
	}
	return func() {
		st.mu.Lock()
		defer st.mu.Unlock()
		st.rec.inFlight[method]--
	}
}

// Requests returns every recorded request of method, oldest first. Each
// message is a fresh deep copy, so mutating it changes nothing recorded.
// Calls rejected by [Server.RequireToken] or a scripted failure are
// recorded too.
func (s *Server) Requests(method string) []Recorded {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	var out []Recorded
	for _, r := range s.st.rec.requests {
		if r.Method == method {
			r.Message = proto.Clone(r.Message)
			out = append(out, r)
		}
	}
	return out
}

// CallCount returns how many calls of method reached the server, counting
// a streaming call once however many messages it carried.
func (s *Server) CallCount(method string) int {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	return s.st.rec.calls[method]
}

// MaxInFlight returns the largest number of calls of method the server has
// been handling at the same moment, delays included.
func (s *Server) MaxInFlight(method string) int {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	return s.st.rec.peak[method]
}

// ClearRequests forgets every recorded request and call count, so a later
// assertion counts only what happened after this point. Peak concurrency
// is kept.
func (s *Server) ClearRequests() {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	s.st.rec.requests = nil
	s.st.rec.calls = map[string]int{}
}
