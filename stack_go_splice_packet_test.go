package tun

import (
	"bytes"
	"testing"
	"time"

	"github.com/sagernet/sing-tun/gtcpip/header"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func TestGoPacketSpliceCountsSuccessfulFramesInPartialBatch(t *testing.T) {
	const headerSize = header.IPv4MinimumSize + header.UDPMinimumSize
	dropped := new(OutboundQueue)
	dropped.closed.Store(true)
	delivered := make(chan byte, 3)
	device := NewMemoryTun(MemoryTunOptions{
		MTU: 1500,
		Outbound: func(packets []*buf.Buffer) {
			for _, packet := range packets {
				delivered <- packet.Bytes()[headerSize]
				packet.Release()
			}
		},
		Route: func(packet []byte) *OutboundQueue {
			if packet[headerSize] == 2 {
				return dropped
			}
			return nil
		},
	})
	defer device.Close()
	device.attached.Store(true)
	stack := &Go{logger: logger.NOP()}
	engine := &goEngine{stack: stack, platformIO: &goMemoryIO{tun: device, stack: stack}}
	var counted int64
	engine.packetFrameSplice = &goSplicePacket{options: SplicePacketOptions{SpliceOptions: SpliceOptions{
		WriteCounters: []N.CountFunc{func(n int64) { counted += n }},
	}}}
	for i, size := range []int{5, 11, 7} {
		engine.packetFrames[i] = goUDPFrame{length: headerSize, payload: bytes.Repeat([]byte{byte(i + 1)}, size)}
		engine.packetFrameCount++
	}
	engine.flushPacketFrames()
	if counted != 12 {
		t.Fatalf("got %d counted bytes, want 12", counted)
	}
	for _, want := range []byte{1, 3} {
		select {
		case got := <-delivered:
			if got != want {
				t.Fatalf("delivered frame %d, want %d", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("frame %d was not delivered", want)
		}
	}
	if engine.packetFrameCount != 0 || engine.packetFrameSplice != nil {
		t.Fatal("partial batch was not cleared")
	}
}

func TestGoPacketSplicePairScopedReplyMapping(t *testing.T) {
	original := M.ParseSocksaddr("198.18.0.2:45001")
	target := M.ParseSocksaddr("127.0.0.1:45002")
	targetOtherPort := M.ParseSocksaddr("127.0.0.1:45003")
	alternate := M.ParseSocksaddr("127.0.0.2:45004")
	crossFamily := M.ParseSocksaddr("[::1]:45005")
	splice := &goSplicePacket{flowTarget: original}
	check := func(source, want M.Socksaddr) {
		t.Helper()
		if got := splice.mapDownload(source); got != want {
			t.Fatalf("mapDownload(%v) = %v, want %v", source, got, want)
		}
	}
	check(alternate, alternate)
	check(crossFamily, original)

	splice.origin = original
	splice.destination = target
	splice.rewritePort = true
	check(target, original)
	check(targetOtherPort, targetOtherPort)
	check(alternate, alternate)

	splice.options.NAT.FakeIP = true
	check(target, original)
	check(targetOtherPort, original)
	check(alternate, original)
	check(crossFamily, original)
	if mapped := splice.mapUpload(original); mapped != target {
		t.Fatalf("mapUpload(%v) = %v, want %v", original, mapped, target)
	}
}
