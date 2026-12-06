package tun

import (
	"bytes"
	"context"
	"errors"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/logger"
	"io"
	"net/netip"
	"syscall"
	"testing"
	"time"

	N "github.com/sagernet/sing/common/network"
)

func TestGoReceiveFINPendingDecision(t *testing.T) {
	conn, _ := newLocalJumboTestConn(t, false, false)
	conn.engine.deliverInOrder(conn, []byte("tail"))
	conn.access.Lock()
	conn.finReceived = true
	conn.access.Unlock()
	if err := conn.receiveResult(); err != nil {
		t.Fatalf("pending tail must win over FIN: got %v", err)
	}
}

func TestGoReceiveFINTailAllReadPaths(t *testing.T) {
	for _, mode := range []string{"read", "wait", "vector"} {
		t.Run(mode, func(t *testing.T) {
			conn, _ := newLocalJumboTestConn(t, false, false)
			payload := []byte("final bytes arrive before peer FIN")
			conn.engine.deliverInOrder(conn, payload)
			conn.access.Lock()
			conn.finReceived = true
			conn.access.Unlock()
			read := func() ([]byte, error) {
				switch mode {
				case "read":
					data := make([]byte, 128)
					n, err := conn.Read(data)
					return data[:n], err
				case "wait":
					conn.InitializeReadWaiter(N.ReadWaitOptions{})
					data, err := conn.WaitReadBuffer()
					if data == nil {
						return nil, err
					}
					defer data.Release()
					return append([]byte(nil), data.Bytes()...), err
				default:
					a, b := make([]byte, 7), make([]byte, 121)
					n, err := conn.ReadVector([][]byte{a, b})
					return append(a, b...)[:n], err
				}
			}
			data, err := read()
			if err != nil || !bytes.Equal(data, payload) {
				t.Fatalf("tail=%q err=%v", data, err)
			}
			if data, err = read(); len(data) != 0 || !errors.Is(err, io.EOF) {
				t.Fatalf("after tail=%q err=%v", data, err)
			}
		})
	}
}

func TestGoReceiveFINControlErrors(t *testing.T) {
	for _, mode := range []string{"readShut", "reset", "dead-undrainable"} {
		t.Run(mode, func(t *testing.T) {
			conn, _ := newLocalJumboTestConn(t, false, false)
			conn.engine.deliverInOrder(conn, []byte("tail"))
			conn.access.Lock()
			switch mode {
			case "readShut":
				conn.readShut = true
			case "reset":
				conn.err = syscall.ECONNRESET
			default:
				conn.dead = true
				conn.drainable = false
			}
			conn.access.Unlock()
			err := conn.receiveResult()
			if mode == "dead-undrainable" {
				conn.access.Lock()
				conn.dead = false // fixture cleanup owns detach
				conn.access.Unlock()
			}
			if mode == "reset" {
				if !errors.Is(err, syscall.ECONNRESET) {
					t.Fatalf("reset result %v", err)
				}
			} else if !errors.Is(err, io.EOF) {
				t.Fatalf("result %v", err)
			}
		})
	}
}

// The two Go stacks communicate only via in-memory devices; no kernel TUN or
// external sockets are involved. The sender writes once and half-closes.
func TestGoReceiveFINConcurrentWriteCloseWrite(t *testing.T) {
	var left, right *MemoryTun
	relay := func(destination **MemoryTun) func([]*buf.Buffer) {
		return func(packets []*buf.Buffer) {
			for _, p := range packets {
				_, _ = (*destination).Write(p.Bytes())
				p.Release()
			}
		}
	}
	left = NewMemoryTun(MemoryTunOptions{MTU: 1500, Outbound: relay(&right)})
	right = NewMemoryTun(MemoryTunOptions{MTU: 1500, Outbound: relay(&left)})
	options := Options{MTU: 1500}
	a, err := NewGo(StackOptions{Context: context.Background(), Tun: left, TunOptions: options, Logger: logger.NOP()})
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewGo(StackOptions{Context: context.Background(), Tun: right, TunOptions: options, Logger: logger.NOP()})
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Start(); err != nil {
		t.Fatal(err)
	}
	if err = b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close(); _ = b.Close(); _ = left.Close(); _ = right.Close() })
	dst := netip.MustParseAddrPort("198.18.0.2:23053")
	listener, err := b.ListenTCP(dst)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	source := netip.MustParseAddr("198.18.0.1")
	payload := bytes.Repeat([]byte{0x53}, 37)
	for _, mode := range []string{"read", "wait", "vector"} {
		t.Run(mode, func(t *testing.T) {
			for j := 0; j < 100; j++ {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				client, err := a.DialTCP(ctx, source, dst)
				cancel()
				if err != nil {
					t.Fatalf("dial %d: %v", j, err)
				}
				server, err := listener.AcceptTCP()
				if err != nil {
					t.Fatalf("accept %d: %v", j, err)
				}
				_ = server.SetReadDeadline(time.Now().Add(3 * time.Second))
				sent := make(chan error, 1)
				go func() {
					_, err := client.Write(payload)
					if err == nil {
						err = client.CloseWrite()
					}
					sent <- err
				}()
				var got []byte
				switch mode {
				case "read":
					got, err = io.ReadAll(server)
				case "wait":
					server.InitializeReadWaiter(N.ReadWaitOptions{})
					for {
						var p *buf.Buffer
						p, err = server.WaitReadBuffer()
						if p != nil {
							got = append(got, p.Bytes()...)
							p.Release()
						}
						if err != nil {
							break
						}
					}
				default:
					for {
						var a, b [24]byte
						var n int
						n, err = server.ReadVector([][]byte{a[:], b[:]})
						if n <= len(a) {
							got = append(got, a[:n]...)
						} else {
							got = append(got, a[:]...)
							got = append(got, b[:n-len(a)]...)
						}
						if err != nil {
							break
						}
					}
				}
				if mode == "read" {
					if err != nil {
						t.Fatalf("read %d: %v", j, err)
					}
				} else if !errors.Is(err, io.EOF) {
					t.Fatalf("read %d: %v", j, err)
				}
				if !bytes.Equal(got, payload) {
					t.Fatalf("iteration %d: received %d, want %d", j, len(got), len(payload))
				}
				if err := <-sent; err != nil {
					t.Fatalf("write %d: %v", j, err)
				}
				_ = client.Close()
				_ = server.Close()
			}
		})
	}
}

func TestGoReceiveFINDeadDrainable(t *testing.T) {
	conn, _ := newLocalJumboTestConn(t, false, false)
	conn.engine.deliverInOrder(conn, []byte("tail"))
	conn.access.Lock()
	conn.dead = true
	conn.drainable = true
	conn.finReceived = true
	conn.access.Unlock()
	if err := conn.receiveResult(); err != nil {
		t.Fatalf("drainable FIN: %v", err)
	}
	var payload [8]byte
	n, err := conn.Read(payload[:])
	if err != nil || string(payload[:n]) != "tail" {
		t.Fatalf("drainable tail: %q, %v", payload[:n], err)
	}
	if n, err = conn.Read(payload[:]); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("drained FIN: n=%d, err=%v", n, err)
	}
	conn.access.Lock()
	conn.dead = false
	conn.access.Unlock() // fixture cleanup owns detach
}

func TestGoReceiveFINControlReadPaths(t *testing.T) {
	for _, mode := range []string{"read", "wait", "vector"} {
		for _, condition := range []string{"readShut", "reset"} {
			t.Run(mode+"/"+condition, func(t *testing.T) {
				conn, _ := newLocalJumboTestConn(t, false, false)
				conn.access.Lock()
				if condition == "readShut" {
					conn.readShut = true
				} else {
					conn.err = syscall.ECONNRESET
				}
				conn.access.Unlock()
				var err error
				switch mode {
				case "read":
					_, err = conn.Read(make([]byte, 8))
				case "wait":
					conn.InitializeReadWaiter(N.ReadWaitOptions{})
					_, err = conn.WaitReadBuffer()
				default:
					_, err = conn.ReadVector([][]byte{make([]byte, 8)})
				}
				if condition == "readShut" && !errors.Is(err, io.EOF) {
					t.Fatalf("readShut: %v", err)
				}
				if condition == "reset" && !errors.Is(err, syscall.ECONNRESET) {
					t.Fatalf("reset: %v", err)
				}
			})
		}
	}
}
