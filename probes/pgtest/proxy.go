package pgtest

import (
	"net"
	"sync"
	"testing"
	"time"
)

// Proxy forwards TCP connections to one server. Delay is added in each
// direction. Hold and Lose act on what a client sends or receives from then on.
type Proxy struct {
	Port   int
	target string
	delay  time.Duration

	mu       sync.Mutex
	released *sync.Cond
	toServer state
	toClient state
}

type state int

const (
	pass state = iota
	hold       // keep the bytes, in order, until Release
	lose       // drop them, and keep the other side's connection open
)

// NewProxy listens on a free port and forwards to the server on port.
func NewProxy(t testing.TB, port int, delay time.Duration) *Proxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &Proxy{Port: l.Addr().(*net.TCPAddr).Port, delay: delay,
		target: (&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port}).String()}
	p.released = sync.NewCond(&p.mu)
	t.Cleanup(func() { _ = l.Close(); p.Release() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			s, err := net.Dial("tcp", p.target)
			if err != nil {
				_ = c.Close()
				continue
			}
			go p.pipe(c, s, &p.toServer)
			go p.pipe(s, c, &p.toClient)
		}
	}()
	return p
}

// HoldRequests keeps what clients send until Release, like a network that
// delivers a COMMIT late.
func (p *Proxy) HoldRequests() { p.set(&p.toServer, hold) }

// LoseRequests drops what clients send. The server doesn't learn that the
// client is gone.
func (p *Proxy) LoseRequests() { p.set(&p.toServer, lose) }

// LoseReplies drops what the server answers.
func (p *Proxy) LoseReplies() { p.set(&p.toClient, lose) }

// Release forwards what was held and passes everything again.
func (p *Proxy) Release() {
	p.mu.Lock()
	p.toServer, p.toClient = pass, pass
	p.mu.Unlock()
	p.released.Broadcast()
}

func (p *Proxy) set(s *state, v state) { p.mu.Lock(); *s = v; p.mu.Unlock() }

type chunk struct {
	b  []byte
	at time.Time
}

func (p *Proxy) pipe(from, to net.Conn, s *state) {
	q := make(chan chunk, 4096)
	go func() {
		defer close(q)
		for {
			b := make([]byte, 64<<10)
			n, err := from.Read(b)
			if n > 0 {
				q <- chunk{b[:n], time.Now().Add(p.delay)}
			}
			if err != nil {
				return
			}
		}
	}()
	lost := false
	for c := range q {
		p.mu.Lock()
		for *s == hold {
			p.released.Wait()
		}
		lost = lost || *s == lose
		p.mu.Unlock()
		if lost { // a stream with a hole in it can't continue
			continue
		}
		time.Sleep(time.Until(c.at))
		if _, err := to.Write(c.b); err != nil {
			break
		}
	}
	// A lost direction also loses the goodbye: the server keeps an orphan.
	p.mu.Lock()
	for *s == hold {
		p.released.Wait()
	}
	lost = lost || *s == lose
	p.mu.Unlock()
	if !lost {
		_ = to.Close()
	}
	for range q { // let the reader finish
	}
}
