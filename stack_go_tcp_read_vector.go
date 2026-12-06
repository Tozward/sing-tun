package tun

import (
	"context"
	"os"
)

// ReadVector reads currently available bytes into borrowed slices in order.
// Empty slices are ignored. With no readable data it waits as Read does, then
// returns without waiting to fill the vector. No slice is retained on return.
func (c *GoConn) ReadVector(buffers [][]byte) (int, error) {
	if err := c.awaitHandshake(context.Background(), c.readDeadline.Wait()); err != nil {
		return 0, err
	}
	for len(buffers) != 0 && len(buffers[0]) == 0 {
		buffers = buffers[1:]
	}
	if len(buffers) == 0 {
		return 0, nil
	}
	c.readAccess.Lock()
	n, err := c.readVectorLocked(buffers)
	c.readAccess.Unlock()
	c.engine.reapAfterExit()
	return n, err
}

func (c *GoConn) readVectorLocked(buffers [][]byte) (int, error) {
	if !c.readable() {
		return 0, c.receiveResult()
	}
	for {
		select {
		case <-c.readDeadline.Wait():
			return 0, os.ErrDeadlineExceeded
		default:
		}
		available := c.receiveAvailable.Load()
		consumed := c.consumedTail.Load()
		if available > consumed {
			return c.consumeReadVector(buffers, consumed, available, 0), nil
		}
		if err := c.receiveResult(); err != nil {
			return 0, err
		}
		if c.receiveAvailable.Load() > consumed {
			continue
		}
		c.receiveTarget.buffer = nil
		c.receiveTarget.direct = nil
		c.receiveTarget.directVector = buffers
		delivered, err := c.parkReader()
		c.receiveTarget.directVector = nil
		if delivered {
			// Directly delivered data may span multiple slices; any remainder
			// is already published in the receive chain.
			return c.consumeReadVector(buffers, consumed, c.receiveAvailable.Load(), c.receiveTarget.filled), nil
		}
		if err != nil {
			return 0, err
		}
	}
}

func (c *GoConn) consumeReadVector(buffers [][]byte, consumed, available uint64, filled int) int {
	total := filled
	for _, buffer := range buffers {
		if filled >= len(buffer) {
			filled -= len(buffer)
			continue
		}
		tail := consumed + uint64(total)
		if tail >= available {
			break
		}
		remaining := buffer[filled:]
		filled = 0
		if len(remaining) != 0 {
			total += c.copyReceived(remaining, tail, available)
		}
	}
	c.advanceConsumed(total)
	return total
}
