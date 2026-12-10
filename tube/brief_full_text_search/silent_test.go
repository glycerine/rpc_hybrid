package brief

import (
	"testing"
	"time"
)

// A primary drops a backup that has answered nothing for ReplicaTimeout
// (dropSilent). It counted from when the last answered frame was sent,
// which is what read authority must count from, and not from when the
// answer came. A frame that carries a large document is allowed longer
// than ReplicaTimeout to be answered (transferAllowance): the moment its
// answer came, the backup that had just answered was "silent", and if
// the writer looked before the next heartbeat was out it was dropped: a
// new term, and the large frame sent again to every backup.
// TestBigDoc_AtTheFileLimit failed so under the race detector, where the
// frame takes two seconds and ReplicaTimeout is 150ms; with the default
// five seconds, a 100 MB document over a slow link does the same.
func TestRepl_BackupThatJustAnsweredIsNotSilent(t *testing.T) {
	const term, timeout = 3, 150 * time.Millisecond
	now := time.Now()
	began := now.Add(-time.Minute) // the term, and the pump
	// the answer to a frame sent two seconds ago has just come
	p := &pump{peer: "b", since: began, ackTerm: term, ackSent: now.Add(-2 * time.Second), ackAt: now}
	if p.silent(term, began, now, timeout) {
		t.Fatal("a backup whose answer came this instant counts as silent: the frame it answered was sent two seconds ago")
	}
	// it is silent once nothing has come for the timeout
	if !p.silent(term, began, now.Add(timeout), timeout) {
		t.Fatal("a backup that answered nothing for the timeout does not count as silent")
	}
	// an answer of an earlier term is no sign of life in this one
	old := &pump{peer: "b", since: began, ackTerm: term - 1, ackSent: now.Add(-2 * time.Second), ackAt: now}
	if !old.silent(term, began, now, timeout) {
		t.Fatal("an answer of an earlier term counts in this one")
	}
	// a call under way is waited for to its deadline
	busy := &pump{peer: "b", since: began, ackTerm: term, ackSent: now.Add(-2 * time.Second), ackAt: now.Add(-2 * time.Second), callUntil: now.Add(time.Second)}
	if busy.silent(term, began, now, timeout) {
		t.Fatal("a backup with a call under way, within its deadline, counts as silent")
	}
}
