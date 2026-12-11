package route

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func halfClosePair(t *testing.T, timeout time.Duration, serve func(net.Conn)) (*net.TCPConn, <-chan error) {
	t.Helper()
	remote, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { remote.Close() })
	go func() {
		conn, err := remote.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		serve(conn)
	}()
	inbound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { inbound.Close() })
	client, err := net.Dial("tcp", inbound.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	server, err := inbound.Accept()
	if err != nil {
		t.Fatal(err)
	}
	manager := NewConnectionManager(context.Background(), log.NewNOPFactory().Logger())
	manager.halfCloseTimeout = timeout
	closed := make(chan error, 1)
	metadata := adapter.InboundContext{Destination: M.ParseSocksaddr(remote.Addr().String())}
	go manager.NewConnection(context.Background(), N.SystemDialer, server, metadata, func(err error) { closed <- err })
	return client.(*net.TCPConn), closed
}

// The client sends its FIN, the remote reads it and never sends its own.
func TestHalfCloseTimeoutClosesIdleConnection(t *testing.T) {
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	client, closed := halfClosePair(t, 200*time.Millisecond, func(conn net.Conn) {
		_, _ = io.Copy(io.Discard, conn)
		<-hold
	})
	if _, err := client.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("half-closed connection was not closed")
	}
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := client.Read(make([]byte, 1)); err == nil {
		t.Fatal("client connection was not closed")
	}
}

// A remote that keeps answering after the request's FIN, for longer than the
// timeout in total, is not cut: only idle time counts.
func TestHalfCloseTimeoutKeepsActiveConnection(t *testing.T) {
	chunk := bytes.Repeat([]byte{'x'}, 1024)
	const chunks = 15
	client, closed := halfClosePair(t, 200*time.Millisecond, func(conn net.Conn) {
		_, _ = io.Copy(io.Discard, conn)
		for range chunks {
			time.Sleep(100 * time.Millisecond)
			if _, err := conn.Write(chunk); err != nil {
				return
			}
		}
	})
	if _, err := client.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
	got, err := io.ReadAll(client)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != chunks*len(chunk) {
		t.Fatalf("read %d bytes, want %d", len(got), chunks*len(chunk))
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("connection was not closed")
	}
}
