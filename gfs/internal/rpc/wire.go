//for client-> master (for metadata). for client -> chunkserver (for data) for chunkserver -> master for heartbeats. for chunkserver -> chunkserver (for the forwarding chain)

package rpc

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"time"
)

const MaxFrameSize = 256 << 20

var CallTimeout = 30 * time.Second

type Empty struct{ OK bool }

type envelope struct {
	Method  string //request only, as in which handler should run
	Payload []byte //gob encoded request or reply body
	Err     string
}

type RemoteError struct {
	Method string
	Msg    string
}

func (e *RemoteError) Error() string {
	return fmt.Sprintf("rpc %s: %s", e.Method, e.Msg)
}

// one length prefixed msg . TCP is a stream of byres with no message boundareies, so the 4 byte length tells the reader where one message ends
func writeFrame(w io.Writer, payload []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// readFrame reads exactly one message written by writeFrame
func readFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n > MaxFrameSize {
		return nil, fmt.Errorf("rpc: frame of %d bytes exceeds limit", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

//over internet MSB is used, so bigEndian

func encode(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decode(data []byte, v any) error {
	return gob.NewDecoder(bytes.NewReader(data)).Decode(v)
}

// --client side---//
// call sends request to server at the address
func Call(addr, method string, req, resp any) error {
	conn, err := net.DialTimeout("tcp", addr, CallTimeout)
	if err != nil {
		return err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(CallTimeout))

	payload, err := encode(req)
	if err != nil {
		return fmt.Errorf("rpc %s: encode request: %w", method, err)
	}
	msg, err := encode(envelope{Method: method, Payload: payload})
	if err != nil {
		return err
	}
	if err := writeFrame(conn, msg); err != nil {
		return err
	}

	raw, err := readFrame(conn)
	if err != nil {
		return err
	}
	var reply envelope
	if err := decode(raw, &reply); err != nil {
		return err
	}
	if reply.Err != "" {
		return &RemoteError{Method: method, Msg: reply.Err}
	}
	if resp == nil {
		return nil
	}
	return decode(reply.Payload, resp)
}

// --server---//
type Server struct {
	ln       net.Listener
	handlers map[string]func(payload []byte) ([]byte, error) //function and not a method because go cannot take types as a parameter
}

func NewServer(addr string) (*Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &Server{ln: ln, handlers: make(map[string]func([]byte) ([]byte, error))}, nil
}

// addr is the address the server is actually listening on :
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Handler registers fn as the handler for the method.
func Handle[Req, Resp any](s *Server, method string, fn func(*Req) (*Resp, error)) {
	s.handlers[method] = func(payload []byte) ([]byte, error) {
		var req Req
		if err := decode(payload, &req); err != nil {
			return nil, fmt.Errorf("decode request: %w", err)
		}
		resp, err := fn(&req)
		if err != nil {
			return nil, err
		}
		if resp == nil {
			return encode(Empty{})
		}
		return encode(resp)
	}
}

func (s *Server) Serve() error {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil //servers connections until close() is called, we'll define close() below
			}
			return err
		}
		go s.serveConn(conn)
	}
}

func (s *Server) Close() error { return s.ln.Close() }

func (s *Server) serveConn(conn net.Conn) {
	defer conn.Close()
	for {
		raw, err := readFrame(conn)
		if err != nil {
			return // client hung up (io.EOF) or sent garbage: nothing more to do
		}
		var req envelope
		if err := decode(raw, &req); err != nil {
			return
		}

		start := time.Now()

		reply := s.dispatch(req)

		// Log every RPC request and reply (sizes, not the bytes themselves).
		// Shown with -v, or written to the file given by -log.
		slog.Debug("rpc", "method", req.Method, "from", conn.RemoteAddr().String(),
			"req_bytes", len(req.Payload), "resp_bytes", len(reply.Payload),
			"took", time.Since(start), "err", reply.Err)

		out, err := encode(reply)
		if err != nil {
			return
		}
		if err := writeFrame(conn, out); err != nil {
			return
		}

	}
}

func (s *Server) dispatch(req envelope) envelope {
	h, ok := s.handlers[req.Method]
	if !ok {
		return envelope{Err: "unknown method " + req.Method}
	}
	payload, err := h(req.Payload)
	if err != nil {
		return envelope{Err: err.Error()}
	}
	return envelope{Payload: payload}
}

//if a chunkServer sends a heartbeat : rpc.Call(masterAddr, "Heartbeat", &req, &resp).
//encode(req) -> turns the struct into bytes. bytes go inside envelope{Method: "heartbeat", payload: ..} which is encoded again
//writeFrame sends [4 byte length][bytes]  . length needed cuz TCP is a byte stream with no message boundaries
//master's serverConn calls readFrame -> decodes the envelope -> looks up heartbeat in handlers
