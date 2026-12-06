//go:build darwin && cgo

package dnsinfo

import (
	"sync"
	"testing"
)

func TestCopyConcurrent(t *testing.T) {
	var group sync.WaitGroup
	for range 16 {
		group.Add(1)
		go func() {
			defer group.Done()
			for range 25 {
				_ = Copy()
			}
		}()
	}
	group.Wait()
}
