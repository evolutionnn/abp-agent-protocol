package countconn

import (
	"context"
	"io"
	"net"
	"testing"
)

func TestCountsBothSides(t *testing.T) {
	var srvC, cliC Counter
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := Listener(raw, &srvC)
	defer ln.Close()

	done := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer c.Close()
		buf := make([]byte, 5)
		if _, err := io.ReadFull(c, buf); err != nil {
			done <- err
			return
		}
		_, err = c.Write([]byte("hello world"))
		done <- err
	}()

	c, err := Dialer(&cliC, nil)(context.Background(), "tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	before := cliC.Snapshot()
	if _, err := c.Write([]byte("abcde")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(c, make([]byte, 11)); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	want := Snapshot{BytesIn: 11, BytesOut: 5, Conns: 1}
	if got := cliC.Snapshot(); got != want {
		t.Errorf("client %+v, want %+v", got, want)
	}
	if got := srvC.Snapshot(); got != (Snapshot{BytesIn: 5, BytesOut: 11, Conns: 1}) {
		t.Errorf("server %+v", got)
	}
	if d := cliC.Snapshot().Sub(before); d != (Snapshot{BytesIn: 11, BytesOut: 5}) {
		t.Errorf("delta %+v", d)
	}
}

func TestFailedDialNotCounted(t *testing.T) {
	var c Counter
	fail := func(context.Context, string, string) (net.Conn, error) { return nil, io.ErrUnexpectedEOF }
	if _, err := Dialer(&c, fail)(context.Background(), "tcp", "x:1"); err == nil {
		t.Fatal("want error")
	}
	if c.Snapshot().Conns != 0 {
		t.Error("failed dial counted")
	}
}
