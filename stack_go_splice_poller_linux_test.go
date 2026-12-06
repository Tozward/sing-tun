//go:build linux && !android

package tun

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

type dormantSplicePoller struct {
	goPlatformIO
	poller goPoller
}

func TestGoDormantDownloadClosedCleanTerminal(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fds[0])
	defer unix.Close(fds[1])
	conn := &GoConn{splice: &goSpliceStream{
		socket:         goSocket{fd: fds[0], keepStreamRegistration: true},
		downloadClosed: true,
	}}
	if !new(goEngine).handleDormantSpliceTerminal(conn) || conn.splice == nil {
		t.Fatal("clean terminal event aborted an independently open upload")
	}
}

func (p *dormantSplicePoller) registerSocket(socket *goSocket, token uint32, interest uint8) error {
	return p.poller.registerSocket(socket, token, interest)
}

func (p *dormantSplicePoller) updateSocket(socket *goSocket, interest uint8) error {
	return p.poller.updateSocket(socket, interest)
}

func (p *dormantSplicePoller) unregisterSocket(socket *goSocket) {
	p.poller.unregisterSocket(socket)
}

func TestGoFullSpliceDormantTerminal(t *testing.T) {
	for _, name := range []string{"reset", "download_closed_reset", "hangup_with_queued_data"} {
		t.Run(name, func(t *testing.T) {
			conn, base := newDownloadSpliceTestConn(t)
			platform := &dormantSplicePoller{goPlatformIO: base}
			if err := platform.poller.open(-1); err != nil {
				t.Fatal(err)
			}
			defer platform.poller.close()
			conn.engine.platformIO = platform
			source, peer := downloadSpliceSocketPair(t)
			done := make(chan error, 1)
			if !conn.Splice(&kernelSocket{TCPConn: source}, SpliceOptions{OnClose: func(err error) { done <- err }}) {
				t.Fatal("splice refused")
			}
			conn.engine.drainControlQueue()
			splice := conn.splice
			if splice == nil {
				t.Fatal("splice did not engage")
			}
			defer conn.engine.spliceDetach(conn, io.ErrClosedPipe)
			fd := splice.socket.fd
			capacity := conn.transmitCapacity
			conn.transmitCapacity = 0
			conn.engine.spliceReadPeer(conn)
			if !splice.readStalled || splice.interest != 0 || !splice.socket.registered {
				t.Fatal("full splice did not remain registered while dormant")
			}

			payload := []byte("data pending at HUP")
			var want error
			if name == "reset" || name == "download_closed_reset" {
				if name == "download_closed_reset" {
					splice.readStalled = false
					splice.downloadClosed = true
				}
				want = unix.ECONNRESET
				if err := peer.SetLinger(0); err != nil {
					t.Fatal(err)
				}
			} else {
				// Both halves have now sent FIN, so Linux will report HUP
				// even without EPOLLRDHUP in the dormant interest mask.
				conn.finReceived = true
				conn.engine.spliceCheckUpload(conn)
				if _, err := peer.Write(payload); err != nil {
					t.Fatal(err)
				}
			}
			if err := peer.Close(); err != nil {
				t.Fatal(err)
			}
			var events [4]goSocketEvent
			_, count, err := platform.poller.wait(time.Second, events[:])
			if err != nil || count != 1 || !events[0].terminal {
				t.Fatalf("wait for terminal peer event: count=%d events=%v err=%v", count, events, err)
			}
			conn.engine.handleStreamEvent(conn, events[0])
			if want == nil {
				if conn.splice != splice || splice.downloadClosed || !splice.readStalled {
					t.Fatal("HUP discarded bytes pending at a full window")
				}
				_, count, err = platform.poller.wait(15*time.Millisecond, events[:])
				if err != nil || count != 0 {
					t.Fatalf("dormant HUP remained runnable: count=%d err=%v", count, err)
				}
				conn.transmitCapacity = capacity
				conn.engine.spliceResume(conn)
				conn.engine.spliceReadPeer(conn)
				if end := conn.bufferedTail.Load(); end != 1+uint64(len(payload)) || !conn.finSent {
					t.Fatalf("resumed stream did not deliver complete payload and FIN: tail=%d fin=%v", end, conn.finSent)
				}
			}
			select {
			case got := <-done:
				if !errors.Is(got, want) {
					t.Fatalf("splice close error = %v, want %v", got, want)
				}
			default:
				t.Fatal("dormant terminal event did not complete the splice")
			}
			if conn.splice != nil || splice.socket.registered || platform.poller.registrations != 0 {
				t.Fatal("closed splice left an epoll registration")
			}
			if _, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0); !errors.Is(err, unix.EBADF) {
				t.Fatalf("splice fd still open: %v", err)
			}
		})
	}
}

type dormantKernelProbe struct {
	goPlatformIO
	stalled chan int
	removed chan int
}

func (p *dormantKernelProbe) updateSocket(socket *goSocket, interest uint8) error {
	err := p.goPlatformIO.updateSocket(socket, interest)
	if err == nil && interest == 0 && socket.keepStreamRegistration && socket.registered {
		select {
		case p.stalled <- socket.fd:
		default:
		}
	}
	return err
}

func (p *dormantKernelProbe) unregisterSocket(socket *goSocket) {
	p.goPlatformIO.unregisterSocket(socket)
	if socket.keepStreamRegistration && !socket.registered {
		select {
		case p.removed <- socket.fd:
		default:
		}
	}
}

func TestGoKernelFullSpliceDormantTerminal(t *testing.T) {
	for _, name := range []string{"reset", "hangup_with_queued_data"} {
		t.Run(name, func(t *testing.T) {
			stalled := make(chan int, 1)
			removed := make(chan int, 1)
			fixture := newKernelStackFixture(t, kernelStackConfig{
				mtu: 1500, socketBuffer: 4096,
				prepareStack: func(stack *Go) {
					queues := stack.queueFactory
					stack.queueFactory = func(stack *Go) ([]goPlatformIO, error) {
						platforms, err := queues(stack)
						for i, platform := range platforms {
							platforms[i] = &dormantKernelProbe{goPlatformIO: platform, stalled: stalled, removed: removed}
						}
						return platforms, err
					}
				},
			})
			client, conn := fixture.pair(t, false)
			source, peer := downloadSpliceSocketPair(t)
			deadline := time.Now().Add(8 * time.Second)
			if err := client.SetDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			if err := peer.SetDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			if !conn.Splice(&kernelSocket{TCPConn: source}, SpliceOptions{OnClose: func(err error) { done <- err }}) {
				t.Fatal("splice refused")
			}
			if name != "reset" {
				if err := client.CloseWrite(); err != nil {
					t.Fatal(err)
				}
				var b [1]byte
				if _, err := peer.Read(b[:]); err != io.EOF {
					t.Fatalf("client upload did not close gracefully: %v", err)
				}
			}
			payload := kernelPayload(512<<10, 193)
			if _, err := peer.Write(payload); err != nil {
				t.Fatal(err)
			}
			var fd int
			select {
			case fd = <-stalled:
			case <-time.After(3 * time.Second):
				t.Fatal("did not fill the TUN send window")
			}
			var want error
			if name == "reset" {
				want = unix.ECONNRESET
				if err := peer.SetLinger(0); err != nil {
					t.Fatal(err)
				}
			}
			if err := peer.Close(); err != nil {
				t.Fatal(err)
			}
			if want == nil {
				if err := client.SetReadBuffer(1 << 20); err != nil {
					t.Fatal(err)
				}
				actual, err := io.ReadAll(client)
				if err != nil || !bytes.Equal(actual, payload) {
					t.Fatalf("download after HUP: got %d of %d bytes, %v", len(actual), len(payload), err)
				}
			}
			select {
			case err := <-done:
				if !errors.Is(err, want) {
					t.Fatalf("splice close error = %v, want %v", err, want)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("dormant splice did not release")
			}
			select {
			case got := <-removed:
				if got != fd {
					t.Fatalf("removed epoll fd %d, want %d", got, fd)
				}
			default:
				t.Fatal("splice FD was not unregistered")
			}
			if _, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0); !errors.Is(err, unix.EBADF) {
				t.Fatalf("splice FD still open: %v", err)
			}
		})
	}
}
