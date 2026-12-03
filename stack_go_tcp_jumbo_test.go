package tun

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sagernet/sing-tun/gtcpip/header"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
)

type localJumboStartupLogger struct {
	logger.Logger
	warnings []string
}

func (l *localJumboStartupLogger) Warn(args ...any) {
	l.warnings = append(l.warnings, fmt.Sprint(args...))
}

func TestGoLocalJumboStartupWarning(t *testing.T) {
	for _, test := range []struct {
		name    string
		enabled bool
		address bool
		queue   string
		reason  string
	}{
		{name: "memory_tun", enabled: true, address: true, reason: "platform or TUN device"},
		{name: "virtio_queue", enabled: true, address: true, queue: "virtio", reason: "virtio/GSO"},
		{name: "no_address", enabled: true, queue: "plain", reason: "no local TUN address"},
		{name: "off_by_default", address: true},
		{name: "plain_tun", enabled: true, address: true, queue: "plain"},
	} {
		t.Run(test.name, func(t *testing.T) {
			device := NewMemoryTun(MemoryTunOptions{MTU: 1500})
			t.Cleanup(func() { device.Close() })
			options := Options{MTU: 1500}
			if test.address {
				options.Inet4Address = []netip.Prefix{netip.MustParsePrefix("198.18.0.1/30")}
			}
			output := &localJumboStartupLogger{Logger: logger.NOP()}
			stack, err := NewGo(StackOptions{
				Context: context.Background(), Tun: device, TunOptions: options,
				Logger: output, TCPLocalJumbo: test.enabled,
			})
			if err != nil {
				t.Fatal(err)
			}
			if test.queue != "" {
				factory := stack.queueFactory
				stack.queueFactory = func(stack *Go) ([]goPlatformIO, error) {
					queues, err := factory(stack)
					for i, queue := range queues {
						queues[i] = &localJumboTestIO{goPlatformIO: queue, capable: test.queue == "plain"}
					}
					return queues, err
				}
			}
			if err := stack.Start(); err != nil {
				t.Fatal(err)
			}
			if err := stack.Close(); err != nil {
				t.Fatal(err)
			}
			if test.reason == "" {
				if len(output.warnings) != 0 {
					t.Fatalf("unexpected warnings: %v", output.warnings)
				}
			} else if len(output.warnings) != 1 || !strings.Contains(output.warnings[0], test.reason) {
				t.Fatalf("expected one startup warning about %q, got %v", test.reason, output.warnings)
			}
		})
	}
}

type localJumboTestFrame struct {
	packet []byte
	meta   ForwardFrameMeta
	err    error
}

type localJumboTestIO struct {
	goPlatformIO
	capable         bool
	checksumOffload bool
	segmentOffload  bool
	fail            error
	frames          []localJumboTestFrame
	access          sync.Mutex
}

func (p *localJumboTestIO) supportsTCPLocalJumbo() bool          { return p.capable }
func (p *localJumboTestIO) transmitChecksumOffload() bool        { return p.checksumOffload }
func (p *localJumboTestIO) transmitSegmentOffload() bool         { return p.segmentOffload }
func (*localJumboTestIO) transmitBacklogBelowBatch(*GoConn) bool { return true }
func (p *localJumboTestIO) writeFrame(frame [][]byte, meta ForwardFrameMeta) error {
	p.access.Lock()
	defer p.access.Unlock()
	err := p.fail
	p.fail = nil
	p.frames = append(p.frames, localJumboTestFrame{packet: slices.Concat(frame...), meta: meta, err: err})
	return err
}
func (p *localJumboTestIO) writeData(frame [][]byte, meta ForwardFrameMeta, _ *GoConn, _ uint64) error {
	return p.writeFrame(frame, meta)
}
func (p *localJumboTestIO) writePacket(packet []byte, meta ForwardFrameMeta) error {
	return p.writeFrame([][]byte{packet}, meta)
}

func newLocalJumboTestConn(t *testing.T, ipv6, timestamps bool) (*GoConn, *localJumboTestIO) {
	t.Helper()
	device := NewMemoryTun(MemoryTunOptions{MTU: 1500})
	options := Options{MTU: 1500,
		Inet4Address: []netip.Prefix{netip.MustParsePrefix("10.0.0.2/30")},
		Inet6Address: []netip.Prefix{netip.MustParsePrefix("fd01::2/126")},
	}
	stack, err := NewGo(StackOptions{Context: context.Background(), Tun: device, TunOptions: options,
		Logger: logger.NOP(), TCPCongestionControl: "reno", TCPLocalJumbo: true})
	if err != nil {
		t.Fatal(err)
	}
	platform := &localJumboTestIO{goPlatformIO: &goMemoryIO{stack: stack, tun: device}, capable: true}
	engine := newGoEngine(stack, platform, 1)
	peer, local := M.ParseSocksaddr("10.0.0.2:12000"), M.ParseSocksaddr("203.0.113.1:443")
	ipVersion := uint8(4)
	if ipv6 {
		peer, local = M.ParseSocksaddr("[fd01::2]:12000"), M.ParseSocksaddr("[2001:db8::1]:443")
		ipVersion = 6
	}
	key := flowKey{protocol: uint8(header.TCPProtocolNumber), source: peer.AddrPort(), destination: local.AddrPort()}
	conn := new(GoConn)
	conn.initialize(engine, key, peer, local)
	conn.ipVersion, conn.timestampsEnabled = ipVersion, timestamps
	mss := 1500 - goNetworkHeaderLength(ipVersion) - header.TCPMinimumSize
	if timestamps {
		mss -= goTimestampOptionLength
	}
	conn.effectiveMSS.Store(uint32(mss))
	engine.initializeSession(conn, engine.coarseTime.Load(), 65535)
	conn.phase, conn.state = goPhaseEstablished, goTCPEstablished
	conn.congestionWindow = 4096
	conn.sendPacketPermit.Store(4096)
	conn.sendPermit.Store(1 + 1<<20)
	engine.flows[key] = conn
	close(conn.establishedSignal)
	t.Cleanup(func() {
		engine.detachConn(conn, net.ErrClosed, goDeathImmediate)
		engine.engineState.Store(goEngineExited)
		engine.releaseControlQueue()
		engine.reapDying()
		device.Close()
	})
	return conn, platform
}

func TestGoLocalJumboEligibility(t *testing.T) {
	conn, platform := newLocalJumboTestConn(t, false, true)
	stack := conn.engine.stack
	for _, test := range []struct {
		name    string
		peer    string
		enabled bool
		capable bool
		want    bool
	}{
		{"local4", "10.0.0.2", true, true, true},
		{"local6", "fd01::2", true, true, true},
		{"neighbor_not_local", "10.0.0.1", true, true, false},
		{"same_ipv6_prefix", "fd01::1", true, true, false},
		{"forwarded", "192.0.2.100", true, true, false},
		{"off", "10.0.0.2", false, true, false},
		{"unsupported_device", "10.0.0.2", true, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			stack.tcpLocalJumbo, platform.capable = test.enabled, test.capable
			if got := stack.localJumboPeer(netip.MustParseAddr(test.peer), platform); got != test.want {
				t.Fatalf("eligibility = %v, want %v", got, test.want)
			}
		})
	}
	stack.tcpLocalJumbo = true
	if stack.localJumboPeer(netip.MustParseAddr("10.0.0.2"), platform.goPlatformIO) {
		t.Fatal("MemoryTun enabled local jumbo")
	}
}

func TestGoLocalJumboFrameChecksumsAndBounds(t *testing.T) {
	for _, ipv6 := range []bool{false, true} {
		for _, timestamps := range []bool{false, true} {
			t.Run(fmt.Sprintf("ipv6=%v/timestamps=%v", ipv6, timestamps), func(t *testing.T) {
				conn, platform := newLocalJumboTestConn(t, ipv6, timestamps)
				localMSS := conn.engine.localMSS(conn.ipVersion)
				for _, mss := range []uint32{1, 536, conn.effectiveMSS.Load(), 8191, 32767, 65483, 65463, 65535} {
					conn.effectiveMSS.Store(mss)
					length := conn.frameLength(100000, mss, false)
					if length > goGSOMaxPayload || length < min(int(mss), goGSOMaxPayload) {
						t.Fatalf("MSS %d: aggregate payload %d", mss, length)
					}
					payload := bytes.Repeat([]byte{0x57}, length)
					conn.transmitStore.reserve(1, length)
					conn.transmitStore.writeAt(1, payload)
					segment := goSegment{offset: 1, length: length, flags: header.TCPFlagAck | header.TCPFlagPsh,
						sackBlocks: []goSackBlock{{start: 1, end: 3}, {start: 5, end: 7}, {start: 9, end: 11}}}
					if err := conn.transmitFrame(&segment); err != nil {
						t.Fatal(err)
					}
					frame := platform.frames[len(platform.frames)-1]
					parsed, valid := parseForwardPacket(frame.packet)
					if !valid || !goValidateTransportChecksum(&parsed) || len(frame.packet) > 65535 || frame.meta != (ForwardFrameMeta{}) {
						t.Fatalf("invalid plain packet: length=%d valid=%v meta=%+v", len(frame.packet), valid, frame.meta)
					}
					if !ipv6 && !header.IPv4(frame.packet).IsChecksumValid() {
						t.Fatal("invalid IPv4 header checksum")
					}
					if !bytes.Equal(header.TCP(parsed.transport).Payload(), payload) {
						t.Fatal("aggregate payload changed")
					}
					if conn.effectiveMSS.Load() != mss || conn.engine.localMSS(conn.ipVersion) != localMSS {
						t.Fatal("local jumbo changed negotiated or advertised MSS")
					}
					conn.frameLimit.Store(3 * mss)
					if got := conn.frameLength(100000, mss, false); got > int(3*mss) {
						t.Fatalf("ignored pacing frame limit: %d", got)
					}
					conn.frameLimit.Store(0)
					conn.disableLocalJumbo()
					if got := conn.frameLength(100000, mss, false); got != min(int(mss), goGSOMaxPayload) {
						t.Fatalf("fallback length %d, want MSS %d", got, mss)
					}
					conn.localJumboDisabled.Store(false)
				}
			})
		}
	}
}

func TestGoLocalJumboLargeMSSRetransmitBound(t *testing.T) {
	for _, ipv6 := range []bool{false, true} {
		t.Run(fmt.Sprintf("ipv6=%v", ipv6), func(t *testing.T) {
			conn, platform := newLocalJumboTestConn(t, ipv6, true)
			conn.effectiveMSS.Store(65535)
			payload := bytes.Repeat([]byte{0x64}, 62000)
			if _, err := conn.WriteVector([][]byte{payload}); err != nil {
				t.Fatal(err)
			}
			conn.engine.transmitOnEngine(conn, 0)
			conn.engine.drainDescriptors(conn)
			if n := conn.engine.transmitRetransmit(conn, 1, len(payload), false); n != goGSOMaxPayload {
				t.Fatalf("bounded retransmit length: %d", n)
			}
			if conn.localJumboEnabled() {
				t.Fatal("retransmission did not disable local aggregation")
			}
			for _, frame := range platform.frames {
				parsed, valid := parseForwardPacket(frame.packet)
				if !valid || len(frame.packet) > 65535 || !goValidateTransportChecksum(&parsed) {
					t.Fatalf("invalid large-MSS packet: %d bytes", len(frame.packet))
				}
			}
			if got := conn.frameLength(100000, 65535, false); got != goGSOMaxPayload {
				t.Fatalf("fallback allowed an oversized new packet: %d", got)
			}
		})
	}
}

func TestGoLocalJumboRejectedWriteRecoversAtMSS(t *testing.T) {
	for _, writeError := range []error{syscall.EMSGSIZE, syscall.EINVAL, syscall.ENOBUFS, errGoFrameDropped} {
		t.Run(writeError.Error(), func(t *testing.T) {
			conn, platform := newLocalJumboTestConn(t, false, true)
			platform.fail = fmt.Errorf("device: %w", writeError)
			if writeError == errGoFrameDropped {
				platform.fail = writeError
			}
			payload := bytes.Repeat([]byte{0x35}, 16<<10)
			mss := conn.effectiveMSS.Load()
			if n, err := conn.WriteVector([][]byte{payload[:8192], payload[8192:]}); err != nil || n != len(payload) {
				t.Fatalf("buffering rejected aggregate: %d %v", n, err)
			}
			conn.engine.transmitOnEngine(conn, 0)
			if conn.localJumboEnabled() || conn.effectiveMSS.Load() != mss || conn.err != nil {
				t.Fatal("rejected jumbo did not safely disable aggregation")
			}
			conn.engine.handleDroppedFrames(conn)
			if len(platform.frames) < 2 {
				t.Fatal("rejected jumbo did not enter retransmission recovery")
			}
			for _, frame := range platform.frames[1:] {
				parsed, valid := parseForwardPacket(frame.packet)
				if !valid || len(header.TCP(parsed.transport).Payload()) > int(mss) || !goValidateTransportChecksum(&parsed) {
					t.Fatal("recovery emitted an invalid or oversized retransmission")
				}
			}
		})
	}
	conn, _ := newLocalJumboTestConn(t, false, true)
	if err := conn.localJumboWriteResult(syscall.EIO, 10000); err != syscall.EIO || !conn.localJumboEnabled() {
		t.Fatal("unrelated device error was hidden")
	}
	conn.disableLocalJumbo()
	if err := conn.localJumboWriteResult(syscall.ENOBUFS, 10000); err != errGoFrameDropped {
		t.Fatal("a jumbo already in flight during fallback must still recover at the MSS")
	}
}

func TestGoLocalJumboConcurrentFallbackKeepsPacketBound(t *testing.T) {
	conn, _ := newLocalJumboTestConn(t, true, true)
	conn.effectiveMSS.Store(32767)
	var writers sync.WaitGroup
	writers.Add(1)
	go func() {
		defer writers.Done()
		for range 10000 {
			conn.localJumboDisabled.Store(true)
			conn.localJumboDisabled.Store(false)
		}
	}()
	for range 10000 {
		if length := conn.frameLength(100000, 32767, false); length+goHeaderScratchSize > 65535 {
			t.Errorf("fallback race expanded payload beyond the IP limit: %d", length)
			break
		}
	}
	writers.Wait()
}

func TestGoLocalJumboValidatedPacketTooBigDisablesAggregation(t *testing.T) {
	conn, platform := newLocalJumboTestConn(t, false, true)
	if _, err := conn.WriteVector([][]byte{bytes.Repeat([]byte{0x42}, 16000)}); err != nil {
		t.Fatal(err)
	}
	conn.engine.transmitOnEngine(conn, 0)
	quoted, valid := parseEmbedded(platform.frames[0].packet)
	if !valid {
		t.Fatal("cannot quote aggregate")
	}
	invalid := quoted
	invalid.payload = slices.Clone(quoted.payload)
	header.TCP(invalid.payload).SetSequenceNumber(conn.sendISN + 1<<24)
	conn.engine.inputPacketTooBig(&invalid, 1500)
	if !conn.localJumboEnabled() {
		t.Fatal("unrelated quoted sequence disabled aggregation")
	}
	mss := conn.effectiveMSS.Load()
	conn.engine.inputPacketTooBig(&quoted, 1500)
	if conn.localJumboEnabled() || conn.effectiveMSS.Load() != mss {
		t.Fatal("valid MTU feedback must disable aggregation even at the current path MTU")
	}
}

func TestGoWriteVectorBorrowsAndPreservesOrder(t *testing.T) {
	conn, platform := newLocalJumboTestConn(t, false, true)
	parts := [][]byte{bytes.Repeat([]byte{0x31}, 8191), nil, bytes.Repeat([]byte{0x32}, 8193), bytes.Repeat([]byte{0x33}, 15000)}
	payload := bytes.Join(parts, nil)
	if n, err := conn.WriteVector(parts); err != nil || n != len(payload) {
		t.Fatalf("vector write: %d %v", n, err)
	}
	conn.engine.transmitOnEngine(conn, 0)
	for _, part := range parts {
		clear(part)
	}
	stored := bytes.Join(conn.transmitStore.appendRuns(nil, 1, len(payload)), nil)
	if !bytes.Equal(stored, payload) {
		t.Fatal("borrowed slices were retained after return")
	}
	var actual []byte
	for _, frame := range platform.frames {
		parsed, valid := parseForwardPacket(frame.packet)
		if !valid || frame.meta != (ForwardFrameMeta{}) {
			t.Fatalf("invalid vector output valid=%v meta=%+v packetlen=%d", valid, frame.meta, len(frame.packet))
		}
		actual = append(actual, header.TCP(parsed.transport).Payload()...)
	}
	if !bytes.Equal(actual, payload) {
		t.Fatal("vector output reordered or lost data")
	}
	conn.engine.drainDescriptors(conn)
	previous := uint64(1)
	for _, descriptor := range conn.scoreboard.entries {
		if descriptor.endOffset-previous > uint64(conn.effectiveMSS.Load()) {
			t.Fatal("aggregate changed per-MSS congestion accounting")
		}
		previous = descriptor.endOffset
	}
	if previous != 1+uint64(len(payload)) {
		t.Fatal("descriptor accounting lost bytes")
	}
}

func TestGoWriteVectorPartialDeadline(t *testing.T) {
	conn, _ := newLocalJumboTestConn(t, false, true)
	conn.transmitCapacity = 4096
	if err := conn.SetWriteDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte{0x21}, 4097)
	n, err := conn.WriteVector([][]byte{payload[:2000], payload[2000:]})
	if n != 4096 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("partial deadline: n=%d err=%v", n, err)
	}
	conn.engine.transmitOnEngine(conn, 0)
	if conn.bufferedTail.Load() != 4097 || conn.transmittedTail.Load() != 4097 {
		t.Fatal("copied prefix was not published before backpressure")
	}
}

func TestGoWriteVectorCloseUnblocksPartialWrite(t *testing.T) {
	conn, _ := newLocalJumboTestConn(t, false, true)
	conn.transmitCapacity = 4096
	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	go func() {
		n, err := conn.WriteVector([][]byte{make([]byte, 2048), make([]byte, 8192)})
		done <- result{n, err}
	}()
	deadline := time.Now().Add(time.Second)
	for conn.bufferedTail.Load() != 4097 {
		if time.Now().After(deadline) {
			t.Fatal("writer did not reach backpressure")
		}
		time.Sleep(time.Millisecond)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-done:
		if got.n != 4096 || !errors.Is(got.err, net.ErrClosed) {
			t.Fatalf("close interrupted vector: n=%d err=%v", got.n, got.err)
		}
	case <-time.After(time.Second):
		t.Fatal("close left vector writer blocked")
	}
}

func TestGoWriteVectorConcurrentCallsDoNotInterleave(t *testing.T) {
	conn, _ := newLocalJumboTestConn(t, false, true)
	a := [][]byte{bytes.Repeat([]byte{'A'}, 1000), bytes.Repeat([]byte{'a'}, 1000)}
	b := [][]byte{bytes.Repeat([]byte{'B'}, 1000), bytes.Repeat([]byte{'b'}, 1000)}
	done := make(chan error, 2)
	for _, parts := range [][][]byte{a, b} {
		go func() {
			n, err := conn.WriteVector(parts)
			if err == nil && n != 2000 {
				err = fmt.Errorf("short vector write: %d", n)
			}
			done <- err
		}()
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	stored := bytes.Join(conn.transmitStore.appendRuns(nil, 1, 4000), nil)
	ab := bytes.Join(append(slices.Clone(a), b...), nil)
	ba := bytes.Join(append(slices.Clone(b), a...), nil)
	if !bytes.Equal(stored, ab) && !bytes.Equal(stored, ba) {
		t.Fatal("concurrent vector calls interleaved their buffers")
	}
}

// Exercise real transmitLoop decisions: a large plain local frame is not GSO,
// including when a device supports checksum offload without segmentation.
func TestGoLocalJumboOffloadCapabilities(t *testing.T) {
	t.Run("revoked_memory", testGoTransmitOffloadRevocation)
	for _, ipv6 := range []bool{false, true} {
		for _, timestamps := range []bool{false, true} {
			for _, mode := range []string{"plain", "checksum", "segmentation"} {
				for _, writer := range []string{"vector", "buffer"} {
					t.Run(fmt.Sprintf("ipv6=%v/ts=%v/%s/%s", ipv6, timestamps, mode, writer), func(t *testing.T) {
						conn, platform := newLocalJumboTestConn(t, ipv6, timestamps)
						platform.checksumOffload = mode != "plain"
						platform.segmentOffload = mode == "segmentation"
						payload := kernelPayload(48<<10, 117)
						if writer == "vector" {
							if n, err := conn.WriteVector([][]byte{payload[:8191], payload[8191:]}); err != nil || n != len(payload) {
								t.Fatalf("write: %d %v", n, err)
							}
						} else {
							buffer := buf.NewSize(conn.FrontHeadroom() + len(payload))
							buffer.Resize(conn.FrontHeadroom(), 0)
							common.Must1(buffer.Write(payload))
							if err := conn.WriteBuffer(buffer); err != nil {
								t.Fatal(err)
							}
						}
						conn.engine.transmitOnEngine(conn, 0)
						var actual []byte
						for _, frame := range platform.frames {
							parsed, valid := parseForwardPacket(frame.packet)
							if !valid || len(frame.packet) > 65535 {
								t.Fatalf("invalid frame length=%d", len(frame.packet))
							}
							if frame.meta.needsChecksum != platform.checksumOffload {
								t.Fatalf("checksum metadata: %+v", frame.meta)
							}
							if (frame.meta.gsoSize > 0) != platform.segmentOffload {
								t.Fatalf("segmentation metadata: %+v", frame.meta)
							}
							if frame.meta.gsoSize > 0 && frame.meta.gsoSize != uint16(conn.effectiveMSS.Load()) {
								t.Fatal("GSO changed MSS")
							}
							if mode == "plain" && !goValidateTransportChecksum(&parsed) {
								t.Fatal("invalid software TCP checksum")
							}
							if !ipv6 && !header.IPv4(frame.packet).IsChecksumValid() {
								t.Fatal("invalid IPv4 checksum")
							}
							actual = append(actual, header.TCP(parsed.transport).Payload()...)
						}
						if !bytes.Equal(actual, payload) {
							t.Fatal("lost or reordered output")
						}
					})
				}
			}
		}
	}
}

// Revoke the memory device's offload immediately after the transmitter selects
// an offloaded frame. Its writer must retain the frame's original GSO metadata
// and perform software TCP segmentation, rather than emit IP fragments.
type revokeTransmitOffloadIO struct {
	goPlatformIO
	tun *MemoryTun
}

func (p *revokeTransmitOffloadIO) transmitSegmentOffload() bool {
	supported := p.goPlatformIO.transmitSegmentOffload()
	if supported {
		p.tun.SetOffload(false, false, false)
	}
	return supported
}

func testGoTransmitOffloadRevocation(t *testing.T) {
	for _, ipv6 := range []bool{false, true} {
		for _, timestamps := range []bool{false, true} {
			for _, writer := range []string{"vector", "buffer"} {
				t.Run(fmt.Sprintf("ipv6=%v/ts=%v/%s", ipv6, timestamps, writer), func(t *testing.T) {
					conn, _ := newLocalJumboTestConn(t, ipv6, timestamps)
					packets := make(chan []byte, 64)
					device := NewMemoryTun(MemoryTunOptions{
						MTU: 1500, VirtioNetHeader: true,
						ChecksumOffload: true, TCPSegmentationOffload: true,
						Outbound: func(buffers []*buf.Buffer) {
							for _, buffer := range buffers {
								packets <- bytes.Clone(buffer.From(goVirtioHeaderLength))
								buffer.Release()
							}
						},
					})
					t.Cleanup(func() { device.Close() })
					device.attached.Store(true)
					memoryIO := &goMemoryIO{stack: conn.engine.stack, tun: device}
					conn.engine.platformIO = &revokeTransmitOffloadIO{goPlatformIO: memoryIO, tun: device}
					// Memory devices do not qualify for the plain native TUN extension.
					conn.localJumbo = false
					payload := kernelPayload(48<<10, 119)
					if writer == "vector" {
						if n, err := conn.WriteVector([][]byte{payload[:8191], payload[8191:]}); err != nil || n != len(payload) {
							t.Fatalf("write: %d %v", n, err)
						}
					} else {
						buffer := buf.NewSize(conn.FrontHeadroom() + len(payload))
						buffer.Resize(conn.FrontHeadroom(), 0)
						common.Must1(buffer.Write(payload))
						if err := conn.WriteBuffer(buffer); err != nil {
							t.Fatal(err)
						}
					}
					conn.engine.transmitOnEngine(conn, 0)
					if device.offload.Load() != 0 {
						t.Fatal("test did not revoke the selected frame's offload")
					}
					var actual []byte
					count := 0
					deadline := time.NewTimer(time.Second)
					defer deadline.Stop()
					for len(actual) < len(payload) {
						select {
						case packet := <-packets:
							parsed, valid := parseForwardPacket(packet)
							if !valid || !goValidateTransportChecksum(&parsed) {
								t.Fatal("revoked offload produced an IP fragment or invalid TCP checksum")
							}
							tcp := header.TCP(parsed.transport)
							if len(tcp.Payload()) > int(conn.effectiveMSS.Load()) || len(packet) > device.MTU() {
								t.Fatalf("software TCP segment exceeded MSS/MTU: payload=%d packet=%d", len(tcp.Payload()), len(packet))
							}
							if !ipv6 && !header.IPv4(packet).IsChecksumValid() {
								t.Fatal("invalid software IPv4 checksum")
							}
							if tcp.SequenceNumber() != conn.sendISN+1+uint32(len(actual)) {
								t.Fatal("software TCP segments arrived out of order")
							}
							actual = append(actual, tcp.Payload()...)
							count++
						case <-deadline.C:
							t.Fatalf("software TCP segmentation stalled after %d bytes", len(actual))
						}
					}
					if count < 2 || !bytes.Equal(actual, payload) {
						t.Fatal("software TCP segmentation lost or reordered output")
					}
				})
			}
		}
	}
}
