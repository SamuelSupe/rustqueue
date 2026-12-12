package main

import (
	"testing"
	"time"
)

func TestBoundedLedgerCompactsContiguousProgress(t *testing.T) {
	l := newLedger(100)
	const total = 50_000
	for seq := uint64(1); seq <= total; seq++ {
		l.recordAck(seq)
		// Deliver in small out-of-order batches of 4.
		if seq%4 == 0 {
			for offset := uint64(0); offset < 4; offset++ {
				l.recordConsume(seq - offset)
			}
		}
	}
	rep := buildReport(l, "soak_test", time.Second)
	if rep.Acknowledged != total || rep.ConsumedUnique != total {
		t.Fatalf("expected %d/%d, got ack=%d unique=%d", total, total, rep.Acknowledged, rep.ConsumedUnique)
	}
	if rep.Missing != 0 || rep.Duplicate != 0 || rep.UnconfirmedConsumed != 0 {
		t.Fatalf("unexpected errors in report: %+v", rep)
	}
	if rep.VerifiedFloor != total {
		t.Fatalf("expected verified floor %d, got %d", total, rep.VerifiedFloor)
	}
	if rep.PeakPending > 16 {
		t.Fatalf("ledger failed to stay bounded: peak_pending=%d", rep.PeakPending)
	}
}

func TestBoundedLedgerCountsDuplicatesMissingAndUnconfirmed(t *testing.T) {
	l := newLedger(2)
	// Consume before ack race on seq 1.
	l.recordConsume(1)
	l.recordAck(1)
	// Late duplicate after compaction.
	l.recordConsume(1)
	// Ambiguous failed publish on seq 2 that still arrived on consumer.
	l.recordPublishError(2)
	l.recordConsume(2)
	// Seq 3 acknowledged and consumed twice before compaction.
	l.recordAck(3)
	l.recordConsume(3)
	l.recordConsume(3)
	// Seq 4 acknowledged, never consumed (missing).
	l.recordAck(4)
	// Seq 5 acknowledged and consumed to advance past seq 2's grace window.
	l.recordAck(5)
	l.recordConsume(5)

	rep := buildReport(l, "soak_edge", 5*time.Second)
	if rep.Acknowledged != 4 {
		t.Fatalf("expected 4 acknowledged, got %d", rep.Acknowledged)
	}
	if rep.ConsumedUnique != 3 {
		t.Fatalf("expected 3 unique consumed, got %d", rep.ConsumedUnique)
	}
	if rep.Missing != 1 {
		t.Fatalf("expected 1 missing, got %d", rep.Missing)
	}
	if rep.Duplicate != 2 {
		t.Fatalf("expected 2 duplicates, got %d", rep.Duplicate)
	}
	if rep.UnconfirmedConsumed != 1 {
		t.Fatalf("expected 1 unconfirmed delivery, got %d", rep.UnconfirmedConsumed)
	}
	if rep.PublishErrors != 1 {
		t.Fatalf("expected 1 publish error, got %d", rep.PublishErrors)
	}
}

func TestLedgerDoesNotRetainDeliveredSuffixBehindMissingMessage(t *testing.T) {
	l := newLedger(4)
	l.recordAck(1)
	l.recordPublishError(2)
	l.recordConsume(2)
	for seq := uint64(3); seq <= 50_000; seq++ {
		l.recordAck(seq)
		l.recordConsume(seq)
	}
	l.recordConsume(10)
	before := buildReport(l, "gap", time.Second)
	if before.Missing != 1 || before.VerifiedFloor != 0 || before.ConsumedUnique != 49_998 ||
		before.UnconfirmedConsumed != 1 || before.Duplicate != 1 || before.PeakPending > 8 {
		t.Fatalf("a single delayed delivery must not retain the full run: %+v", before)
	}
	l.recordConsume(1)
	after := buildReport(l, "gap", time.Second)
	if after.Missing != 0 || after.VerifiedFloor != 50_000 || after.ConsumedUnique != 49_999 ||
		after.UnconfirmedConsumed != 1 || after.Duplicate != 1 {
		t.Fatalf("ledger did not close the gap correctly: %+v", after)
	}
}
