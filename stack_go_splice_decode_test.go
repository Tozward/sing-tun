//go:build (linux && !android) || (darwin && !ios)

package tun

import (
	"errors"
	"io"
	"syscall"
	"testing"

	"github.com/sagernet/sing-tun/gtcpip/header"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/logger"
	N "github.com/sagernet/sing/common/network"
)

type decodeFailureOwner struct{}

func (*decodeFailureOwner) SyscallConn() (syscall.RawConn, error) { return nil, nil }
func (*decodeFailureOwner) Close() error                          { return nil }
func (*decodeFailureOwner) Attach(io.Closer) (io.Closer, bool)    { return nil, true }
func (*decodeFailureOwner) Detach()                               {}

type decodeFailureIO struct{ goPlatformIO }

func (*decodeFailureIO) unregisterSocket(*goSocket) {}

func TestGoPacketSpliceDecodeErrorFlushesBeforeClose(t *testing.T) {
	const headerSize = header.IPv4MinimumSize + header.UDPMinimumSize
	device := NewMemoryTun(MemoryTunOptions{MTU: 1500, Outbound: func(packets []*buf.Buffer) {
		for _, packet := range packets {
			packet.Release()
		}
	}})
	defer device.Close()
	device.attached.Store(true)
	stack := &Go{logger: logger.NOP()}
	engine := &goEngine{stack: stack, platformIO: &decodeFailureIO{goPlatformIO: &goMemoryIO{tun: device, stack: stack}}}
	var counted int64
	closed := false
	splice := &goSplicePacket{owner: &decodeFailureOwner{}, socket: goSocket{fd: -1}}
	splice.options.WriteCounters = []N.CountFunc{func(n int64) {
		if closed {
			t.Error("counter called after OnClose")
		}
		counted += n
	}}
	splice.options.OnClose = func(error) {
		if counted != 3 || engine.packetFrameCount != 0 {
			t.Errorf("OnClose before pending frames flushed: count=%d frames=%d", counted, engine.packetFrameCount)
		}
		closed = true
	}
	w := &GoPacketConn{splice: splice}
	splice.token = engine.allocateSpliceToken(nil, w)
	engine.packetFrameSplice = splice
	engine.packetFrames[0] = goUDPFrame{length: headerSize, payload: []byte{1, 2, 3}}
	engine.packetFrameCount = 1
	engine.packetSpliceDecodeError(w, errors.New("bad offload frame"))
	engine.flushPacketFrames() // Matches packetSpliceRead's deferred flush.
	if !closed || counted != 3 {
		t.Fatalf("close=%v count=%d", closed, counted)
	}
}
