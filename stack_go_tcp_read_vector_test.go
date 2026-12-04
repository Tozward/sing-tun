package tun

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"runtime"
	"testing"
	"time"
)

func TestGoReadVectorOrderAndBounds(t *testing.T) {
	conn, _ := newLocalJumboTestConn(t, false, false)
	payload := make([]byte, goSlabSize+85)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	before := conn.consumedTail.Load()
	conn.engine.deliverInOrder(conn, payload)
	if n, err := conn.ReadVector([][]byte{nil, {}, nil}); n != 0 || err != nil || conn.consumedTail.Load() != before {
		t.Fatalf("empty vector consumed data: n=%d consumed=%d err=%v", n, conn.consumedTail.Load(), err)
	}

	first, second := make([]byte, goSlabSize-4), make([]byte, 18)
	capacity := len(first) + len(second)
	n, err := conn.ReadVector([][]byte{nil, first, {}, second, nil})
	if n != capacity || err != nil || !bytes.Equal(first, payload[:len(first)]) || !bytes.Equal(second, payload[len(first):capacity]) {
		t.Fatalf("first vector out of order or beyond capacity: n=%d err=%v", n, err)
	}
	if consumed := conn.consumedTail.Load(); consumed != before+uint64(capacity) {
		t.Fatalf("receive consumption = %d, want %d", consumed, before+uint64(capacity))
	}
	// Caller memory may be reused immediately. It must not alias either the
	// unread chain data or a later delivery into an idle connection.
	clear(first)
	clear(second)
	remaining := payload[capacity:]
	tail := bytes.Repeat([]byte{0xff}, len(remaining)+7)
	last := bytes.Repeat([]byte{0xfe}, 16)
	n, err = conn.ReadVector([][]byte{tail, last})
	if n != len(remaining) || err != nil || !bytes.Equal(tail[:n], remaining) || !bytes.Equal(tail[n:], bytes.Repeat([]byte{0xff}, 7)) || !bytes.Equal(last, bytes.Repeat([]byte{0xfe}, 16)) {
		t.Fatalf("second vector did not return only available bytes: n=%d err=%v", n, err)
	}
	conn.engine.drainControlQueue()
	conn.engine.deliverInOrder(conn, []byte{0x73})
	if !bytes.Equal(first, make([]byte, len(first))) || !bytes.Equal(second, make([]byte, len(second))) {
		t.Fatal("connection retained a completed vector")
	}
	if n, err = conn.ReadVector([][]byte{last}); n != 1 || err != nil || last[0] != 0x73 {
		t.Fatalf("fresh delivery n=%d err=%v", n, err)
	}
}

type readVectorTestResult struct {
	n   int
	err error
}

func awaitReadVectorTestResult(t *testing.T, done <-chan readVectorTestResult) readVectorTestResult {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(2 * time.Second):
		t.Fatal("vector read did not wake")
		return readVectorTestResult{}
	}
}

func startParkedReadVectorTest(t *testing.T, conn *GoConn, buffers [][]byte) <-chan readVectorTestResult {
	t.Helper()
	done := make(chan readVectorTestResult, 1)
	go func() {
		n, err := conn.ReadVector(buffers)
		done <- readVectorTestResult{n, err}
	}()
	deadline := time.Now().Add(time.Second)
	for !conn.readerParked.Load() && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if !conn.readerParked.Load() {
		t.Fatal("vector read did not park")
	}
	return done
}

func TestGoReadVectorParkedAcrossSlices(t *testing.T) {
	conn, _ := newLocalJumboTestConn(t, false, false)
	first, second := make([]byte, 3), bytes.Repeat([]byte{0xfd}, 32)
	done := startParkedReadVectorTest(t, conn, [][]byte{nil, first, nil, second})
	if target := conn.postedTarget.Load(); target == nil || len(target.directVector) != 3 {
		t.Fatal("parked reader did not post its vector")
	}
	payload := []byte("direct and buffered")
	conn.engine.deliverInOrder(conn, payload)
	result := awaitReadVectorTestResult(t, done)
	if result.n != len(payload) || result.err != nil || !bytes.Equal(first, payload[:len(first)]) || !bytes.Equal(second[:len(payload)-len(first)], payload[len(first):]) {
		t.Fatalf("vector did not combine posted and buffered data: %+v", result)
	}
	if conn.receiveChain.held.Load() != 0 || conn.windowMessage.queued.Load() {
		t.Fatal("directly delivered vector allocated slabs or queued a window update")
	}
	if conn.postedTarget.Load() != nil || conn.receiveTarget.target != nil || conn.receiveTarget.direct != nil || conn.receiveTarget.directVector != nil {
		t.Fatal("returned vector was retained by the receive target")
	}
	conn.engine.deliverInOrder(conn, []byte("next packet"))
	if !bytes.Equal(first, payload[:len(first)]) || !bytes.Equal(second[len(payload)-len(first):], bytes.Repeat([]byte{0xfd}, len(second)-len(payload)+len(first))) {
		t.Fatal("later delivery changed borrowed caller memory")
	}
}

func TestGoReadVectorDirectPrefixThenBufferedPacket(t *testing.T) {
	conn, _ := newLocalJumboTestConn(t, false, false)
	first, second, third := make([]byte, 2), make([]byte, 3), make([]byte, 5)
	copy(first, "ab")
	copy(second, "cde")
	consumed := conn.consumedTail.Load()
	conn.receiveNext = consumed + 5
	conn.receiveAvailable.Store(conn.receiveNext)
	conn.engine.deliverInOrder(conn, []byte("fghi"))
	n := conn.consumeReadVector([][]byte{first, nil, second, {}, third}, consumed, conn.receiveAvailable.Load(), 5)
	if n != 9 || string(first)+string(second)+string(third[:4]) != "abcdefghi" {
		t.Fatalf("direct prefix plus buffered packet: n=%d first=%q second=%q third=%q", n, first, second, third)
	}
}

func TestGoReadVectorParkedLargeDeliveryNoSlab(t *testing.T) {
	conn, _ := newLocalJumboTestConn(t, false, false)
	first, second, third := make([]byte, 8192), make([]byte, 8192), make([]byte, 8192)
	payload := make([]byte, 20000)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	done := startParkedReadVectorTest(t, conn, [][]byte{first, nil, second, third})
	conn.engine.deliverInOrder(conn, payload)
	result := awaitReadVectorTestResult(t, done)
	if result.n != len(payload) || result.err != nil || !bytes.Equal(first, payload[:8192]) || !bytes.Equal(second, payload[8192:16384]) || !bytes.Equal(third[:3616], payload[16384:]) {
		t.Fatalf("direct large vector: %+v", result)
	}
	if conn.receiveChain.held.Load() != 0 || conn.windowMessage.queued.Load() {
		t.Fatal("large direct vector allocated slab or queued window update")
	}
	if conn.receiveTarget.directVector != nil {
		t.Fatal("large direct vector retained caller slices")
	}
}

func TestGoReadVectorDeadline(t *testing.T) {
	conn, _ := newLocalJumboTestConn(t, false, false)
	buffer := make([]byte, 8)
	done := startParkedReadVectorTest(t, conn, [][]byte{buffer})
	expired := time.Now().Add(-time.Second)
	if err := conn.SetReadDeadline(expired); err != nil {
		t.Fatal(err)
	}
	result := awaitReadVectorTestResult(t, done)
	if result.n != 0 || !errors.Is(result.err, os.ErrDeadlineExceeded) {
		t.Fatalf("parked deadline: %+v", result)
	}
	if conn.postedTarget.Load() != nil || conn.receiveTarget.direct != nil || conn.receiveTarget.directVector != nil {
		t.Fatal("deadline retained a caller slice")
	}
	conn.engine.deliverInOrder(conn, []byte("late"))
	if n, err := conn.ReadVector([][]byte{buffer}); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("read bypassed the deadline with buffered data: n=%d err=%v", n, err)
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	if n, err := conn.ReadVector([][]byte{buffer[:1], buffer[1:]}); n != 4 || err != nil || string(buffer[:n]) != "late" {
		t.Fatalf("reset deadline lost input: n=%d err=%v", n, err)
	}
}

func TestGoReadVectorCloseWakesReader(t *testing.T) {
	for _, half := range []bool{false, true} {
		name := "close"
		if half {
			name = "close-read"
		}
		t.Run(name, func(t *testing.T) {
			conn, _ := newLocalJumboTestConn(t, false, false)
			done := startParkedReadVectorTest(t, conn, [][]byte{make([]byte, 8)})
			expected, closeConn := net.ErrClosed, conn.Close
			if half {
				expected, closeConn = io.EOF, conn.CloseRead
			}
			if err := closeConn(); err != nil {
				t.Fatal(err)
			}
			result := awaitReadVectorTestResult(t, done)
			if result.n != 0 || !errors.Is(result.err, expected) {
				t.Fatalf("closed reader: %+v, want %v", result, expected)
			}
			if conn.postedTarget.Load() != nil || conn.receiveTarget.direct != nil || conn.receiveTarget.directVector != nil {
				t.Fatal("close retained a caller slice")
			}
		})
	}
}
