//go:build windows

package machinelock

import (
	"context"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Creating a numbered slot record while the previous one is delete-pending
// under a share-delete handle fails on Windows with "Access is denied" (5) or
// a sharing violation (32) instead of "already exists". AcquireSlot must
// treat that as "not claimable right now" and poll again, not hand the error
// to the waiter.
func TestSlotAcquireRetriesTransientClaimCreateError(t *testing.T) {
	gate := t.TempDir()

	var denied bool
	original := slotClaimCreate
	slotClaimCreate = func(path string, v any) error {
		if !denied && strings.HasSuffix(path, "slot-0.json") {
			denied = true
			return syscall.Errno(32)
		}
		return original(path, v)
	}
	t.Cleanup(func() { slotClaimCreate = original })

	h, waited, err := AcquireSlot(context.Background(), SlotOptions{
		GateDir: gate, Limit: 1, Command: "waiter", Poll: time.Millisecond,
	})
	require.NoError(t, err, "a transient claim create error is polled through, not returned")
	require.True(t, waited, "the admission came on a retry poll, not the first attempt")
	require.True(t, denied, "the first slot-0.json create was denied")
	require.NoError(t, h.Release())
}

// Any other claim create error still surfaces: with the slot never claimable
// the wait ends in the slot-wait timeout, never a raw create error, and the
// waiter record is cleaned up.
func TestSlotAcquireReturnsNonTransientClaimCreateError(t *testing.T) {
	gate := t.TempDir()

	original := slotClaimCreate
	slotClaimCreate = func(path string, v any) error {
		if strings.HasSuffix(path, "slot-0.json") {
			return syscall.Errno(5)
		}
		return original(path, v)
	}
	t.Cleanup(func() { slotClaimCreate = original })

	waitC := make(chan time.Time, 1)
	done := make(chan error, 1)
	go func() {
		_, _, aerr := AcquireSlot(context.Background(), SlotOptions{
			GateDir: gate, Limit: 1, Command: "waiter",
			Poll: time.Millisecond, waitC: waitC,
		})
		done <- aerr
	}()
	waitC <- time.Now()
	err := <-done
	require.ErrorIs(t, err, ErrSlotWaitTimeout, "a persistent denied claim must end in the slot-wait timeout, not a raw create error")
	var te *SlotTimeoutError
	require.ErrorAs(t, err, &te)
	slotWaitFor(t, "waiter record removal", func() bool {
		return slotCountRecords(t, filepath.Join(gate, "waiters")) == 0
	})
}
