package rpc

import (
	"bytes"
	"errors"
	"testing"
)

type echoReq struct {
	Msg  string
	Data []byte
}
type echoResp struct {
	Msg  string
	Data []byte
}

// startEchoServer runs a server with two handlers: "echo" and "fail".
func startEchoServer(t *testing.T) string {
	t.Helper()
	srv, err := NewServer("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	Handle(srv, "echo", func(r *echoReq) (*echoResp, error) {
		return &echoResp{Msg: "got: " + r.Msg, Data: r.Data}, nil
	})
	Handle(srv, "fail", func(r *echoReq) (*echoResp, error) {
		return nil, errors.New("boom")
	})
	go srv.Serve()
	t.Cleanup(func() { srv.Close() })
	return srv.Addr()
}

func TestCallRoundTrip(t *testing.T) {
	addr := startEchoServer(t)
	var resp echoResp
	if err := Call(addr, "echo", &echoReq{Msg: "hi"}, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Msg != "got: hi" {
		t.Fatalf("unexpected reply %q", resp.Msg)
	}
}

func TestCallLargePayload(t *testing.T) {
	addr := startEchoServer(t)
	data := bytes.Repeat([]byte{0xAB}, 5<<20) // 5 MB, like a data push
	var resp echoResp
	if err := Call(addr, "echo", &echoReq{Data: data}, &resp); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(resp.Data, data) {
		t.Fatal("payload corrupted in transit")
	}
}

func TestHandlerErrorBecomesRemoteError(t *testing.T) {
	addr := startEchoServer(t)
	err := Call(addr, "fail", &echoReq{}, nil)
	var re *RemoteError
	if !errors.As(err, &re) || re.Msg != "boom" {
		t.Fatalf("want RemoteError(boom), got %v", err)
	}
}

func TestUnknownMethod(t *testing.T) {
	addr := startEchoServer(t)
	err := Call(addr, "nope", &echoReq{}, nil)
	var re *RemoteError
	if !errors.As(err, &re) {
		t.Fatalf("want RemoteError, got %v", err)
	}
}

func TestDeadServer(t *testing.T) {
	err := Call("127.0.0.1:1", "echo", &echoReq{}, nil) // nothing listens on port 1
	if err == nil {
		t.Fatal("expected a connection error")
	}
}
