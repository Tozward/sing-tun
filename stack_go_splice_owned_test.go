//go:build (linux && !android) || (darwin && !ios)

package tun

import (
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitOwnedClosed(t *testing.T, source *net.TCPConn) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		raw, err := source.SyscallConn()
		if err == nil {
			err = raw.Control(func(uintptr) {})
		}
		if errors.Is(err, net.ErrClosed) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("asynchronous original close did not complete")
}

func TestDirectionalOwnedRequiresBothAndPreservesDuplicate(t *testing.T) {
	for _, first := range []string{"upload", "download"} {
		for _, bothOwned := range []bool{false, true} {
			t.Run(first+map[bool]string{false: "/one-owned", true: "/both-owned"}[bothOwned], func(t *testing.T) {
				c, _ := newDownloadSpliceTestConn(t)
				source, peer := downloadSpliceSocketPair(t)
				up := func() bool { return c.SpliceUploadOwned(source, UploadSpliceOptions{}) }
				down := func() bool {
					if bothOwned {
						return c.SpliceDownloadOwned(source, DownloadSpliceOptions{})
					}
					return c.SpliceDownload(source, DownloadSpliceOptions{})
				}
				a, b := up, down
				if first == "download" {
					a, b = down, up
				}
				if !a() {
					t.Fatal("first declined")
				}
				c.engine.drainControlQueue()
				if _, err := source.SyscallConn(); err != nil {
					t.Fatalf("single direction closed socket: %v", err)
				}
				other, _ := downloadSpliceSocketPair(t)
				if c.SpliceDownloadOwned(other, DownloadSpliceOptions{}) {
					t.Fatal("different socket accepted")
				}
				if !b() {
					t.Fatal("second declined")
				}
				c.engine.drainControlQueue()
				var err error
				if bothOwned {
					waitOwnedClosed(t, source)
				} else if _, err = source.Write([]byte("x")); err != nil {
					t.Fatalf("caller socket closed: %v", err)
				}
				if bothOwned {
					payload := []byte("engine duplicate remains writable")
					c.engine.deliverInOrder(c, payload)
					c.engine.flushSpliceDirty()
					got := make([]byte, len(payload))
					if _, err = io.ReadFull(peer, got); err != nil || !bytes.Equal(got, payload) {
						t.Fatalf("duplicate upload: %v", err)
					}
					if err = source.Close(); !errors.Is(err, net.ErrClosed) {
						t.Fatalf("repeat Close: %v", err)
					}
				}
			})
		}
	}
}
func TestDirectionalOwnedRegisterFailureKeepsOriginal(t *testing.T) {
	c, p := newDownloadSpliceTestConn(t)
	source, _ := downloadSpliceSocketPair(t)
	if !c.SpliceUploadOwned(source, UploadSpliceOptions{}) || !c.SpliceDownloadOwned(source, DownloadSpliceOptions{}) {
		t.Fatal("declined")
	}
	p.registerErr = errors.New("injected register failure")
	c.engine.drainControlQueue()
	if _, err := source.Write([]byte("open")); err != nil {
		t.Fatalf("closed on register failure: %v", err)
	}
}
func TestDirectionalOwnedOtherEndsBeforeHandoff(t *testing.T) {
	for _, first := range []string{"upload", "download"} {
		t.Run(first, func(t *testing.T) {
			c, _ := newDownloadSpliceTestConn(t)
			source, peer := downloadSpliceSocketPair(t)
			if first == "upload" {
				if !c.SpliceUploadOwned(source, UploadSpliceOptions{}) {
					t.Fatal("up declined")
				}
				c.engine.drainControlQueue()
				c.engine.acceptFin(c)
				c.engine.spliceAfterInput(c)
				c.engine.flushSpliceDirty()
				if !c.SpliceDownloadOwned(source, DownloadSpliceOptions{}) {
					t.Fatal("down declined")
				}
			} else {
				if !c.SpliceDownloadOwned(source, DownloadSpliceOptions{}) {
					t.Fatal("down declined")
				}
				c.engine.drainControlQueue()
				_ = peer.CloseWrite()
				directionalSpliceWait(t, func() bool { return c.splice == nil || !c.splice.downloadEnabled }, func() { c.engine.spliceReadPeer(c) })
				if !c.SpliceUploadOwned(source, UploadSpliceOptions{}) {
					t.Fatal("up declined")
				}
			}
			c.engine.drainControlQueue()
			if _, err := source.SyscallConn(); err != nil {
				t.Fatalf("closed after first direction ended: %v", err)
			}
		})
	}
}
func TestDirectionalOwnedCancelRace(t *testing.T) {
	for range 64 {
		c, _ := newDownloadSpliceTestConn(t)
		source, _ := downloadSpliceSocketPair(t)
		var up, down atomic.Int32
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			c.SpliceUploadOwned(source, UploadSpliceOptions{OnWriteDone: func(error) { up.Add(1) }})
		}()
		go func() {
			defer wg.Done()
			c.SpliceDownloadOwned(source, DownloadSpliceOptions{OnReadDone: func(error) { down.Add(1) }})
		}()
		go func() { defer wg.Done(); _ = c.Close() }()
		wg.Wait()
		c.engine.drainControlQueue()
		if up.Load() > 1 || down.Load() > 1 {
			t.Fatal("repeated callback")
		}
	}
}

func TestDirectionalOwnedConcurrentOriginalClose(t *testing.T) {
	for range 64 {
		c, _ := newDownloadSpliceTestConn(t)
		source, _ := downloadSpliceSocketPair(t)
		if !c.SpliceUploadOwned(source, UploadSpliceOptions{}) || !c.SpliceDownloadOwned(source, DownloadSpliceOptions{}) {
			t.Fatal("handoff declined")
		}
		var wg sync.WaitGroup
		wg.Add(1)
		go func() { defer wg.Done(); _ = source.Close() }()
		c.engine.drainControlQueue()
		wg.Wait()
		if _, err := source.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("original not closed: %v", err)
		}
	}
}

func TestDirectionalOwnedDifferentOppositeSocket(t *testing.T) {
	for _, first := range []string{"upload", "download"} {
		t.Run(first, func(t *testing.T) {
			c, _ := newDownloadSpliceTestConn(t)
			source, _ := downloadSpliceSocketPair(t)
			other, _ := downloadSpliceSocketPair(t)
			var accepted bool
			if first == "upload" {
				if !c.SpliceUploadOwned(source, UploadSpliceOptions{}) {
					t.Fatal("first declined")
				}
				c.engine.drainControlQueue()
				accepted = c.SpliceDownloadOwned(other, DownloadSpliceOptions{})
			} else {
				if !c.SpliceDownloadOwned(source, DownloadSpliceOptions{}) {
					t.Fatal("first declined")
				}
				c.engine.drainControlQueue()
				accepted = c.SpliceUploadOwned(other, UploadSpliceOptions{})
			}
			if accepted {
				t.Fatal("opposite direction accepted different socket")
			}
			if _, err := source.SyscallConn(); err != nil {
				t.Fatalf("first socket closed: %v", err)
			}
		})
	}
}
func TestDirectionalOwnedRegistrationFailsAfterFirstActive(t *testing.T) {
	c, p := newDownloadSpliceTestConn(t)
	source, _ := downloadSpliceSocketPair(t)
	if !c.SpliceUploadOwned(source, UploadSpliceOptions{}) {
		t.Fatal("upload declined")
	}
	c.engine.drainControlQueue()
	if c.splice == nil || !c.splice.uploadEnabled {
		t.Fatal("first not active")
	}
	p.registerErr = errors.New("injected after upload activated")
	if !c.SpliceDownloadOwned(source, DownloadSpliceOptions{}) {
		t.Fatal("download declined")
	}
	c.engine.drainControlQueue()
	if _, err := source.Write([]byte("open")); err != nil {
		t.Fatalf("closed on second registration failure: %v", err)
	}
}

func TestDirectionalOwnedCloseDoesNotBlockEngine(t *testing.T) {
	c, _ := newDownloadSpliceTestConn(t)
	source, _ := downloadSpliceSocketPair(t)
	if !c.SpliceUploadOwned(source, UploadSpliceOptions{}) || !c.SpliceDownloadOwned(source, DownloadSpliceOptions{}) {
		t.Fatal("handoff declined")
	}
	raw, err := source.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	controlled := make(chan error, 1)
	go func() { controlled <- raw.Control(func(uintptr) { close(entered); <-release }) }()
	<-entered
	finished := make(chan struct{})
	go func() { c.engine.drainControlQueue(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(time.Second):
		close(release)
		<-controlled
		t.Fatal("engine blocked in original Close")
	}
	close(release)
	if err := <-controlled; err != nil {
		t.Fatal(err)
	}
	waitOwnedClosed(t, source)
}
