package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/half0wl/railtail/internal/logger"

	"tailscale.com/tsnet"
)

const (
	// keepAlivePeriod is the TCP keepalive interval set on every connection
	// whose type supports it.
	keepAlivePeriod = 30 * time.Second

	// halfCloseReplyTimeout is how long the target may take to finish its
	// reply after the caller has half-closed (finished sending).
	halfCloseReplyTimeout = 5 * time.Minute

	dirCallerToTarget = "caller-to-target"
	dirTargetToCaller = "target-to-caller"
)

var errReplyTimeout = errors.New("target did not finish its reply within the time limit after the caller half-closed")

// closeWriter is implemented by connections that can close only their write
// side. *net.TCPConn has it, and so does the gVisor connection tsnet returns,
// which is why this is an interface check and not a *net.TCPConn check.
type closeWriter interface {
	CloseWrite() error
}

type keepAliveSetter interface {
	SetKeepAlive(keepalive bool) error
	SetKeepAlivePeriod(d time.Duration) error
}

// setKeepAlive turns on TCP keepalive on conn if its type supports it and
// reports whether it did.
func setKeepAlive(conn net.Conn) bool {
	ka, ok := conn.(keepAliveSetter)
	if !ok {
		return false
	}

	if err := ka.SetKeepAlive(true); err != nil {
		return false
	}

	return ka.SetKeepAlivePeriod(keepAlivePeriod) == nil
}

// pipeResult describes how a forwarded connection ended.
type pipeResult struct {
	FirstEnded    string // direction whose copy ended first
	Err           error  // why the connection ended, nil if it ended cleanly
	BytesToTarget int64
	BytesToCaller int64
	Duration      time.Duration
}

// pipeConns copies data both ways between caller and target until the
// connection is over, and closes both before it returns.
//
//   - If the caller finishes sending cleanly (half-close), the target's write
//     side is half-closed too and the reply may run for up to replyTimeout.
//   - If the target side ends, or either copy fails, both connections are
//     closed at once so neither end is left holding a dead connection.
func pipeConns(caller, target net.Conn, replyTimeout time.Duration) pipeResult {
	start := time.Now()

	var closeOnce sync.Once
	closeBoth := func() {
		closeOnce.Do(func() {
			caller.Close()
			target.Close()
		})
	}
	defer closeBoth()

	type copyResult struct {
		dir string
		n   int64
		err error
	}

	done := make(chan copyResult, 2)

	go func() {
		n, err := io.Copy(target, caller)
		done <- copyResult{dirCallerToTarget, n, err}
	}()

	go func() {
		n, err := io.Copy(caller, target)
		done <- copyResult{dirTargetToCaller, n, err}
	}()

	first := <-done
	res := pipeResult{FirstEnded: first.dir, Err: first.err}

	var second copyResult

	if first.dir == dirCallerToTarget && first.err == nil {
		// The caller is done sending. Tell the target, then wait for the
		// reply, but not forever. A target type without CloseWrite cannot be
		// told, so it only gets the time limit.
		if cw, ok := target.(closeWriter); ok {
			if err := cw.CloseWrite(); err != nil {
				res.Err = fmt.Errorf("failed to half-close target: %w", err)
				closeBoth()
			}
		}

		timer := time.AfterFunc(replyTimeout, closeBoth)
		second = <-done

		if res.Err == nil {
			res.Err = second.err

			if !timer.Stop() && second.err != nil {
				res.Err = errReplyTimeout
			}
		}

		timer.Stop()
	} else {
		// The target side ended, or a copy failed. Close both now. The other
		// copy then stops with a "closed connection" error, which is our own
		// doing and is not reported.
		closeBoth()
		second = <-done
	}

	for _, c := range []copyResult{first, second} {
		if c.dir == dirCallerToTarget {
			res.BytesToTarget = c.n
		} else {
			res.BytesToCaller = c.n
		}
	}

	res.Duration = time.Since(start)

	return res
}

func fwdTCP(lstConn net.Conn, ts *tsnet.Server, targetAddr string) error {
	defer lstConn.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tsConn, err := ts.Dial(ctx, "tcp", targetAddr)
	if err != nil {
		return fmt.Errorf("failed to dial tailscale node: %w", err)
	}

	defer tsConn.Close()

	callerKeepAlive := setKeepAlive(lstConn)
	targetKeepAlive := setKeepAlive(tsConn)

	res := pipeConns(lstConn, tsConn, halfCloseReplyTimeout)

	attrs := []any{
		slog.String("remote-addr", lstConn.RemoteAddr().String()),
		slog.String("target", targetAddr),
		slog.String("first-ended", res.FirstEnded),
		slog.Int64("bytes-to-target", res.BytesToTarget),
		slog.Int64("bytes-to-caller", res.BytesToCaller),
		slog.String("duration", res.Duration.Round(time.Millisecond).String()),
		slog.Bool("caller-keepalive", callerKeepAlive),
		slog.Bool("target-keepalive", targetKeepAlive),
	}

	if res.Err != nil {
		logger.Stderr.Error("tcp connection ended", append(attrs, logger.ErrAttr(res.Err))...)
	} else {
		logger.Stdout.Info("tcp connection ended", attrs...)
	}

	return nil
}
