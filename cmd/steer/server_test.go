package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
)

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0") // any free port
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

type result struct {
	body string
	err  error
}

func get(url string) result {
	resp, err := http.Get(url)
	if err != nil {
		return result{err: err}
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return result{string(b), err}
}

// SIGTERM in the middle of a request: the request still finishes, and only
// then does steer stop.
func TestShutdownLetsRequestsFinish(t *testing.T) {
	entered := make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		time.Sleep(200 * time.Millisecond)
		io.WriteString(w, "finished")
	})
	ln := listen(t)
	addr := ln.Addr().String()

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- run(ctx, newServer(h, time.Second, time.Second), ln, 5*time.Second) }()

	got := make(chan result, 1)
	go func() { got <- get("http://" + addr) }()
	<-entered
	cancel() // what SIGTERM does in main

	if r := <-got; r.err != nil || r.body != "finished" {
		t.Errorf("request in flight got %q, %v; want it to finish", r.body, r.err)
	}
	if err := <-runErr; err != nil {
		t.Errorf("run returned %v, want a clean shutdown", err)
	}
	if c, err := net.Dial("tcp", addr); err == nil {
		c.Close()
		t.Error("steer accepted a new connection after shutting down")
	}
}

// A request that won't finish can't hold steer up forever: after the drain
// timeout, it's cut off.
func TestShutdownCutsOffAfterDrainTimeout(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	ln := listen(t)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- run(ctx, newServer(h, time.Second, time.Second), ln, 100*time.Millisecond) }()

	got := make(chan result, 1)
	go func() { got <- get("http://" + ln.Addr().String()) }()
	<-entered
	start := time.Now()
	cancel()

	if err := <-runErr; err == nil {
		t.Error("run returned nil, want an error saying requests were cut off")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("shutdown took %s, want about 100ms", elapsed)
	}
	if r := <-got; r.err == nil {
		t.Errorf("request got %q with no error, want its connection closed", r.body)
	}
}

// A client that starts a request and never finishes the headers.
func TestSlowClientIsDisconnected(t *testing.T) {
	ln := listen(t)
	srv := newServer(http.NotFoundHandler(), 100*time.Millisecond, time.Minute)
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fmt.Fprint(c, "GET / HTTP/1.1\r\nHost: steer\r\n") // no blank line: headers never end

	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	start := time.Now()
	_, err = io.ReadAll(c) // returns when steer closes the connection
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("steer was still holding the connection after 2s")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("took %s to disconnect, want about 100ms", elapsed)
	}
}

// A client that sends one request, then keeps the connection open and idle.
func TestIdleConnectionIsClosed(t *testing.T) {
	ln := listen(t)
	srv := newServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}), time.Second, 100*time.Millisecond)
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fmt.Fprint(c, "GET / HTTP/1.1\r\nHost: steer\r\n\r\n")
	br := bufio.NewReader(c)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	io.ReadAll(resp.Body)
	resp.Body.Close()

	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	start := time.Now()
	_, err = br.ReadByte()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("want steer to close the idle connection, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("took %s to close, want about 100ms", elapsed)
	}
}
