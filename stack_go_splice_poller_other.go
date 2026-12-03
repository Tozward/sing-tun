//go:build !linux

package tun

func (*goSocket) enableStreamPollRetention() {}

func (*goEngine) handleDormantSpliceTerminal(*GoConn) bool { return false }
