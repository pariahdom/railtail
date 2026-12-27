package main

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

// memConn is an in-memory net.Conn that, unlike net.Pipe, supports half-close
// (CloseWrite) and lets a test make the peer's reads fail with a chosen error.
type memConn struct {
	r *io.PipeReader
	w *io.PipeWriter
}

// memPipe returns the two ends of an in-memory connection.
func memPipe() (*memConn, *memConn) {
	r1, w1 := io.Pipe()
	r2, w2 := io.Pipe()

	return &memConn{r: r1, w: w2}, &memConn{r: r2, w: w1}
}

func (c *memConn) Read(p []byte) (int, error)  { return c.r.Read(p) }
func (c *memConn) Write(p []byte) (int, error) { return c.w.Write(p) }
func (c *memConn) CloseWrite() error           { return c.w.Close() }

func (c *memConn) Close() error {
	c.w.Close()
	return c.r.Close()
}

// fail makes the peer's next read return err, like a connection reset.
func (c *memConn) fail(err error) { c.w.CloseWithError(err) }

func (c *memConn) LocalAddr() net.Addr              { return memAddr{} }
func (c *memConn) RemoteAddr() net.Addr             { return memAddr{} }
func (c *memConn) SetDeadline(time.Time) error      { return nil }
func (c *memConn) SetReadDeadline(time.Time) error  { return nil }
func (c *memConn) SetWriteDeadline(time.Time) error { return nil }

type memAddr struct{}

func (memAddr) Network() string { return "mem" }
func (memAddr) String() string  { return "mem" }

const testWait = 5 * time.Second

// startPipe runs pipeConns between two in-memory connections and returns the
// far ends: what the caller holds and what the target holds.
func startPipe(replyTimeout time.Duration) (caller, target *memConn, result <-chan pipeResult) {
	caller, proxyCallerSide := memPipe()
	proxyTargetSide, target := memPipe()

	ch := make(chan pipeResult, 1)

	go func() {
		ch <- pipeConns(proxyCallerSide, proxyTargetSide, replyTimeout)
	}()

	return caller, target, ch
}

func waitResult(t *testing.T, result <-chan pipeResult) pipeResult {
	t.Helper()

	select {
	case res := <-result:
		return res
	case <-time.After(testWait):
		t.Fatal("pipeConns did not return")
		return pipeResult{}
	}
}

// readAllWithin reads until EOF or error, failing the test if that takes too
// long. A hang here is exactly the production bug.
func readAllWithin(t *testing.T, r io.Reader, who string) ([]byte, error) {
	t.Helper()

	type out struct {
		b   []byte
		err error
	}

	ch := make(chan out, 1)

	go func() {
		b, err := io.ReadAll(r)
		ch <- out{b, err}
	}()

	select {
	case o := <-ch:
		return o.b, o.err
	case <-time.After(testWait):
		t.Fatalf("%s was not told the connection ended", who)
		return nil, nil
	}
}

func mustWrite(t *testing.T, w io.Writer, s string) {
	t.Helper()

	if _, err := w.Write([]byte(s)); err != nil {
		t.Fatalf("write %q: %v", s, err)
	}
}

func mustRead(t *testing.T, r io.Reader, want string) {
	t.Helper()

	buf := make([]byte, len(want))
	if _, err := io.ReadFull(r, buf); err != nil {
		t.Fatalf("read %q: %v", want, err)
	}

	if string(buf) != want {
		t.Fatalf("read %q, want %q", buf, want)
	}
}

// The production failure: the target replies and closes while the caller
// keeps its side open. The caller must see the reply and then the end of the
// connection, without having to close or time out first.
func TestPipeConnsTargetClosesFirst(t *testing.T) {
	caller, target, result := startPipe(time.Minute)

	mustWrite(t, caller, "request")
	mustRead(t, target, "request")

	go func() {
		target.Write([]byte("reply"))
		target.Close()
	}()

	got, _ := readAllWithin(t, caller, "caller")
	if string(got) != "reply" {
		t.Fatalf("caller got %q, want %q", got, "reply")
	}

	res := waitResult(t, result)

	if res.FirstEnded != dirTargetToCaller {
		t.Errorf("FirstEnded = %q, want %q", res.FirstEnded, dirTargetToCaller)
	}

	if res.Err != nil {
		t.Errorf("Err = %v, want nil", res.Err)
	}

	if res.BytesToTarget != 7 || res.BytesToCaller != 5 {
		t.Errorf("bytes to target/caller = %d/%d, want 7/5", res.BytesToTarget, res.BytesToCaller)
	}
}

// The caller sends its request and half-closes. The target must see the end
// of the request, and its reply must still reach the caller in full.
func TestPipeConnsCallerHalfClosesFirst(t *testing.T) {
	caller, target, result := startPipe(time.Minute)

	go func() {
		caller.Write([]byte("request"))
		caller.CloseWrite()
	}()

	got, err := readAllWithin(t, target, "target")
	if err != nil || string(got) != "request" {
		t.Fatalf("target got %q, %v; want %q and a clean end of request", got, err, "request")
	}

	go func() {
		target.Write([]byte("a reply sent after the half-close"))
		target.Close()
	}()

	got, _ = readAllWithin(t, caller, "caller")
	if string(got) != "a reply sent after the half-close" {
		t.Fatalf("caller got %q", got)
	}

	res := waitResult(t, result)

	if res.FirstEnded != dirCallerToTarget {
		t.Errorf("FirstEnded = %q, want %q", res.FirstEnded, dirCallerToTarget)
	}

	if res.Err != nil {
		t.Errorf("Err = %v, want nil", res.Err)
	}

	if res.BytesToTarget != 7 || res.BytesToCaller != 33 {
		t.Errorf("bytes to target/caller = %d/%d, want 7/33", res.BytesToTarget, res.BytesToCaller)
	}
}

// The caller half-closes and the target never finishes its reply. The time
// limit must end the connection for both ends.
func TestPipeConnsHalfCloseReplyTimeLimit(t *testing.T) {
	caller, target, result := startPipe(50 * time.Millisecond)

	caller.CloseWrite()

	res := waitResult(t, result)

	if !errors.Is(res.Err, errReplyTimeout) {
		t.Errorf("Err = %v, want %v", res.Err, errReplyTimeout)
	}

	if res.FirstEnded != dirCallerToTarget {
		t.Errorf("FirstEnded = %q, want %q", res.FirstEnded, dirCallerToTarget)
	}

	readAllWithin(t, caller, "caller")

	if _, err := target.Write([]byte("late")); err == nil {
		t.Error("target could still write after the time limit")
	}
}

// The target connection fails partway through the reply. The caller must get
// what was sent and then be told the connection is over.
func TestPipeConnsTargetErrorsMidStream(t *testing.T) {
	caller, target, result := startPipe(time.Minute)

	errReset := errors.New("connection reset by peer")

	go func() {
		target.Write([]byte("partial"))
		target.fail(errReset)
	}()

	got, _ := readAllWithin(t, caller, "caller")
	if string(got) != "partial" {
		t.Fatalf("caller got %q, want %q", got, "partial")
	}

	res := waitResult(t, result)

	if res.FirstEnded != dirTargetToCaller {
		t.Errorf("FirstEnded = %q, want %q", res.FirstEnded, dirTargetToCaller)
	}

	if !errors.Is(res.Err, errReset) {
		t.Errorf("Err = %v, want %v", res.Err, errReset)
	}

	if res.BytesToCaller != 7 {
		t.Errorf("BytesToCaller = %d, want 7", res.BytesToCaller)
	}

	if _, err := caller.Write([]byte("more")); err == nil {
		t.Error("caller could still write after the target failed")
	}
}

func TestSetKeepAlive(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("no loopback listener: %v", err)
	}
	defer ln.Close()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if !setKeepAlive(conn) {
		t.Error("setKeepAlive on a real TCP connection = false, want true")
	}

	mem, _ := memPipe()
	if setKeepAlive(mem) {
		t.Error("setKeepAlive on a connection without keepalive support = true, want false")
	}
}
