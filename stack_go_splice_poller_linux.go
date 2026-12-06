package tun

import (
	E "github.com/sagernet/sing/common/exceptions"
	"golang.org/x/sys/unix"
)

func (s *goSocket) enableStreamPollRetention() {
	s.keepStreamRegistration = true
}

func (e *goEngine) handleDormantSpliceTerminal(conn *GoConn) bool {
	splice := conn.splice
	if splice == nil || !splice.socket.keepStreamRegistration || splice.interest != 0 || (!splice.readStalled && !splice.downloadClosed) {
		return false
	}
	code, err := unix.GetsockoptInt(splice.socket.fd, unix.SOL_SOCKET, unix.SO_ERROR)
	if err == nil && code != 0 {
		err = unix.Errno(code)
	}
	if err != nil {
		e.abortConn(conn, E.Cause(err, "go: dormant splice peer"))
		return true
	}
	if splice.downloadClosed {
		return true
	}
	// HUP may arrive with unread bytes. Preserve those bytes and let the
	// regular read path see EOF after the TUN window reopens.
	var next [1]byte
	n, _, err := unix.Recvfrom(splice.socket.fd, next[:], unix.MSG_PEEK|unix.MSG_DONTWAIT)
	switch err {
	case nil:
		if n == 0 {
			e.spliceDownloadEOF(conn)
		}
	case unix.EAGAIN, unix.EINTR:
	default:
		e.abortConn(conn, E.Cause(err, "go: dormant splice peer"))
	}
	return true
}
