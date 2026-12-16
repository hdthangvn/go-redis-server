// Lecture 9: lecture 8's single-threaded epoll/kqueue event loop, now with
// graceful shutdown. SIGINT/SIGTERM only set a flag; the loop notices it on
// its next wakeup, finishes the batch it is on, tells connected clients the
// server is going away, closes them, and returns.
package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"go-redis-server/lecture9_graceful_shutdown/internal/command"
	"go-redis-server/lecture9_graceful_shutdown/internal/datastructure"
	"go-redis-server/lecture9_graceful_shutdown/internal/protocol"
	"go-redis-server/lecture9_graceful_shutdown/io_multiplexing"
)

// pending holds, per connection fd, whatever bytes have been read but not
// yet parsed into a full command. Only the single event-loop goroutine ever
// touches this map, so it needs no locking.
var pending = make(map[int][]byte)

// connFds is every open client connection, used to notify and close them on
// shutdown. Like pending, only the event-loop goroutine touches it.
var connFds = make(map[int]struct{})

// shuttingDown is the only state shared with the signal goroutine. It is
// atomic because that goroutine writes it while the loop reads it.
var shuttingDown atomic.Bool

// handleReadable is called once per read-ready event on connFd. It appends
// this read's bytes to whatever was left over from the previous event, then
// executes every complete RESP command it can parse out of the buffer. Any
// trailing partial command stays in pending until the next readable event.
func handleReadable(connFd int) {
	buf := make([]byte, 4096)
	n, err := syscall.Read(connFd, buf)
	if err != nil || n == 0 {
		if err != nil && err != io.EOF {
			fmt.Println("read error:", err)
		}
		closeConn(connFd)
		return
	}

	data := append(pending[connFd], buf[:n]...)
	for {
		cmd, consumed, err := protocol.ParseCommand(data)
		if err == protocol.ErrIncomplete {
			break
		}
		if err != nil {
			fmt.Println("protocol error:", err)
			closeConn(connFd)
			return
		}
		data = data[consumed:]
		if cmd.Name == "" {
			continue
		}

		// handle that request
		reply := command.Handle(cmd)

		if _, err := syscall.Write(connFd, reply); err != nil {
			fmt.Println("write error:", err)
			closeConn(connFd)
			return
		}
	}

	if len(data) == 0 {
		delete(pending, connFd)
	} else {
		leftover := make([]byte, len(data))
		copy(leftover, data)
		pending[connFd] = leftover
	}
}

func closeConn(connFd int) {
	_ = syscall.Close(connFd)
	delete(pending, connFd)
	delete(connFds, connFd)
}

func closeAllConns() {
	for fd := range connFds {
		_, _ = syscall.Write(fd, protocol.EncodeError("ERR server is shutting down"))
		closeConn(fd)
	}
}

func main() {
	ln, err := net.Listen("tcp", ":3000")
	if err != nil {
		fmt.Println("listen error:", err)
		return
	}
	fmt.Println("Server started on port 3000")

	tcpListener := ln.(*net.TCPListener)
	listenerFile, err := tcpListener.File()
	if err != nil {
		fmt.Println("failed to get listener fd:", err)
		return
	}
	defer listenerFile.Close()
	serverFd := int(listenerFile.Fd())

	multiplexer, err := io_multiplexing.CreateIOMultiplexer()
	if err != nil {
		fmt.Println("failed to create io multiplexer:", err)
		return
	}
	defer multiplexer.Close()

	if err := multiplexer.Monitor(io_multiplexing.Event{Fd: serverFd, Op: io_multiplexing.OpRead}); err != nil {
		fmt.Println("failed to monitor listener fd:", err)
		return
	}

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigs
		fmt.Println("\nreceived", sig, "- shutting down")
		shuttingDown.Store(true)
	}()

	// activeExpireInterval bounds multiplexer.Wait() so the loop wakes up
	// on its own even when every connection is idle, and runs the active
	// expiry sweep right here - same goroutine, same iteration, no ticker.
	// It is also the longest a shutdown request can wait before the loop
	// notices it.
	const activeExpireInterval = 100 * time.Millisecond
	lastActiveExpire := time.Now()

	for !shuttingDown.Load() {
		events, err := multiplexer.Wait(int(activeExpireInterval / time.Millisecond))
		if err != nil {
			// EINTR: Go's runtime async-preempts a hot goroutine with SIGURG,
			// which interrupts a blocked epoll_wait/kevent syscall. Benign
			// under load (e.g. redis-benchmark) - just retry, don't log.
			if err == syscall.EINTR {
				continue
			}
			fmt.Println("wait error: ", err)
			continue
		}

		for _, event := range events {
			if event.Fd == serverFd {
				connFd, _, err := syscall.Accept(serverFd)
				if err != nil {
					fmt.Println("accept error:", err)
					continue
				}
				if err := multiplexer.Monitor(io_multiplexing.Event{Fd: connFd, Op: io_multiplexing.OpRead}); err != nil {
					fmt.Println("failed to monitor conn fd:", err)
					_ = syscall.Close(connFd)
					continue
				}
				connFds[connFd] = struct{}{}
				continue
			}

			// handle có event mới cho fd (có data mới hoặc có thể là fd đóng)
			handleReadable(event.Fd)
		}

		// don't use time.sleep() here, because it is blocking function()
		if time.Since(lastActiveExpire) >= activeExpireInterval {
			datastructure.ActiveExpireCycle()
			lastActiveExpire = time.Now()
		}
	}

	fmt.Println("closing", len(connFds), "connections")
	closeAllConns()
	fmt.Println("bye")
}
