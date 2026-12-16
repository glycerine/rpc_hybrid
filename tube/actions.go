package tube

import (
	//"errors"
	"context"
	"fmt"
	//"net"
	//"sort"

	//"io"
	//"os"
	//"net/url"
	//"math"
	//"sort"
	//"sync"
	//cryrand "crypto/rand"
	//"path/filepath"
	//"sync"
	//"sync/atomic"
	"time"

	//rb "github.com/glycerine/rbtree"
	//"github.com/glycerine/greenpack/msgp"
	//"github.com/glycerine/blake3"
	//"github.com/glycerine/idem"
	"github.com/glycerine/rpc_hybrid/tube/leased"
)

var ErrNeedNewSession = fmt.Errorf("need new session")

// CASKeyMustNotExist, passed as oldVersionCAS, makes a CAS create the key
// only if it is absent; if the key exists the CAS is rejected. Versions of
// existing keys start at 1, so -1 never names a real version.
const CASKeyMustNotExist int64 = -1

// prepareCommand restores idle client sessions before submitting user work.
// Like the Session action helpers, it must be called serially by the client.
func (s *Session) prepareCommand(ctx context.Context) error {
	if s.cli.PeerServiceName == TUBE_REPLICA || time.Since(s.lastCommand) <= 30*time.Second {
		s.lastCommand = time.Now()
		return nil
	}
	remote, ok := s.cli.MyPeer.Remotes.Get(s.LeaderPeerID)
	if ok && remote.IncomingCkt != nil && !remote.IncomingCkt.IsClosed() && time.Now().Before(s.SessionIndexEndxTm) {
		s.lastCommand = time.Now()
		return nil
	}

	// Bound recovery even when the caller supplied a background context.
	ctx5, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	fresh, redirect, err := s.cli.CreateNewSession(ctx5, s.LeaderName, s.LeaderURL)
	if err != nil || redirect != nil {
		if fresh != nil {
			fresh.Close()
		}
		url, name, _, reallyLeader, _, findErr := s.cli.HelperFindLeader(ctx5, &s.cli.cfg, "", false, KEEP_CKT_ONLY_IF_LEADER)
		if findErr != nil {
			return findErr
		}
		if !reallyLeader {
			return ErrNeedNewSession
		}
		fresh, _, err = s.cli.CreateNewSession(ctx5, name, url)
	}
	if err != nil {
		return err
	}
	// Keep the caller's Session pointer and context valid, including ctx == s.ctx.
	fresh.Close()
	fresh.ctx, fresh.canc = s.ctx, s.canc
	if s.LastKnownIndex > fresh.LastKnownIndex {
		fresh.LastKnownIndex = s.LastKnownIndex
	}
	*s = *fresh
	return nil
}

// The 9 fsm actions here, on both TubeNode and Session:
// Read, Write, CAS,
// ReadKeyRange, DeleteKey, ShowKeys,
// MakeTable, DeleteTable, RenameTable.

// Write a new value under key, or update key's existing
// value to val if key already exists.
//
// Setting waitForDur = 0 means the Write will
// wait indefinitely for the write to complete, and
// is a reasonable default. This provides strong consistency
// (linearizability) from all live replicas.
//
// Key versioning is used to make Write's action
// linearizable over a global total
// order of writes and reads to all live replicas. Any node can
// issue a Write, and any node can issue a Read, and
// both are linearizable with respect to each other.
// This provides the strongest and most intuitive
// consistency. It also gives us composability --
// a synonym for ease of use.
func (s *TubeNode) Write(ctx context.Context, path, key Key, val Val, waitForDur time.Duration, sess *Session, vtype string, leaseDur time.Duration, leaseAutoDel bool) (tkt *Ticket, err error) {

	if leaseDur != 0 {
		// sanity check
		if leaseDur < 0 || leaseDur > time.Minute*15 {
			return nil, fmt.Errorf("leaseDur out of bounds, must be in [0, 15 minutes]: '%v'", leaseDur)
		}
		if s.name == "" {
			return nil, fmt.Errorf("must have s.name for Leasor to take a lease")
		}
	}

	desc := fmt.Sprintf("write: key(%v) = val(%v)", key, showExternalCluster(val))
	if vtype != "" {
		desc += fmt.Sprintf("; vtype='%v'", vtype)
	}
	if leaseDur > 0 {
		desc += fmt.Sprintf("; leaseDur='%v' requested for Leasor '%v' (autoDel: %v)", leaseDur, s.name, leaseAutoDel)
	}
	tkt = s.NewTicket(desc, path, key, val, s.PeerID, s.name, WRITE, waitForDur, ctx)
	tkt.Vtype = vtype
	if leaseDur > 0 {
		tkt.LeaseRequestDur = leaseDur
		// let leader set this using tkt.RaftLogEntryTm.Add(tkt.LeaseRequestDur)
		//tkt.LeaseUntilTm // set at tube.go:5282 in replicateTicket().
		tkt.Leasor = s.name
		tkt.LeaseAutoDel = leaseAutoDel
	}
	if sess != nil {
		tkt.SessionID = sess.SessionID
		tkt.SessionSerial = sess.SessionSerial
		tkt.MinSessSerialWaiting = sess.MinSessSerialWaiting
		tkt.SessionLastKnownIndex = sess.LastKnownIndex
		//vv("Write set tkt.SessionSerial = %v", tkt.SessionSerial)
	}

	select {
	case s.writeReqCh <- tkt:
		// proceed to wait below for txt.done
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		err = ErrTimeOut
		return
	}

	select {
	case <-tkt.Done.Chan:
		err = tkt.Err
		if sess != nil && tkt.AsOfLogIndex > sess.LastKnownIndex {
			sess.LastKnownIndex = tkt.AsOfLogIndex
		}
		if sess != nil && err == nil {
			if tkt.SessionSerial > sess.MinSessSerialWaiting {
				sess.MinSessSerialWaiting = tkt.SessionSerial
			}
		}
		//vv("Write set err = '%v'", err)
		return
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		err = ErrShutDown
		return
	}
}

// CAS is also known as Compare and Swap.
//
// There are three types of CAS available. They
// are checked in this order, and if one
// is specified the others are ignored. First we check for
// oldVersionCAS, then oldLeaseEpochCAS, the simple oldval based CAS.
//
// oldVersionCAS == CASKeyMustNotExist (-1) is a create-only CAS: it
// writes only if the key is absent.
//
// A zero in oldVersionCAS or a zero in oldLeaseEpochCAS
// means that they are inactive. In inactive oldval is
// passed with len(oldval) == 0.
//
// For example, if oldLeaseEpochCAS is specified, the oldval
// will never be examined during the compare-and-swap; and
// the oldVersionCAS must be nil for oldLeaseEpochCAS to be
// checked at all.
//
// If all three are not specified (oldVersion=0, and oldLeaseEpochCAS=0,
// and oldval=nil), then the CAS is equivalent to a Write.
// The leasing operations are still applied as usual for a Write.
func (s *TubeNode) CAS(ctx context.Context, path, key Key, oldval, newval Val, waitForDur time.Duration, sess *Session, newVtype string, leaseDur time.Duration, leaseAutoDel bool, oldVersionCAS, oldLeaseEpochCAS int64) (tkt *Ticket, err error) {

	if ctx.Err() != nil {
		err = ctx.Err()
		return
	}
	if sess != nil && sess.ctx.Err() != nil {
		// the session was closed (or its node shut down).
		err = ErrNeedNewSession
		return
	}
	//vv("%v past top two CAS session checks", s.name) // not seen.

	if oldVersionCAS < CASKeyMustNotExist {
		return nil, fmt.Errorf("error in call to CAS: oldVersionCAS(%v) must be >= 0, or CASKeyMustNotExist (-1)", oldVersionCAS)
	}
	if oldVersionCAS == CASKeyMustNotExist && (oldLeaseEpochCAS != 0 || len(oldval) > 0) {
		return nil, fmt.Errorf("error in call to CAS: CASKeyMustNotExist cannot be combined with oldval or oldLeaseEpochCAS")
	}
	if oldVersionCAS > 0 && oldLeaseEpochCAS > 0 {
		return nil, fmt.Errorf("error in call to CAS: cannot have both oldVersionCAS and oldLeaseEpochCAS set.")
	}
	if len(oldval) > 0 {
		if oldVersionCAS > 0 || oldLeaseEpochCAS > 0 {
			return nil, fmt.Errorf("error in call to CAS: cannot oldval AND (either oldVersionCAS(%v) and oldLeaseEpochCAS(%v)) set: only one of the CAS will be checked.", oldVersionCAS, oldLeaseEpochCAS)
		}
	}

	if leaseDur != 0 {
		// sanity check
		if leaseDur < 0 || leaseDur > time.Minute*15 {
			return nil, fmt.Errorf("leaseDur out of bounds, must be in [0, 15 minutes]: '%v'", leaseDur)
		}
		if s.name == "" {
			return nil, fmt.Errorf("must have s.name for Leasor to take a lease")
		}
	}

	desc := fmt.Sprintf("cas(path(%v), key(%v) write newval '%v'", path, key, string(newval))
	if len(oldval) > 0 {
		//desc += fmt.Sprintf("; if oldval(len %v) present", len(oldval))
		desc += fmt.Sprintf("; if oldval('%v') present", string(oldval))
	}
	if oldLeaseEpochCAS > 0 {
		desc += fmt.Sprintf("; if oldLeaseEpochCAS == '%v'", oldLeaseEpochCAS)
		//vv("%v oldLeaseEpochCAS = %v", s.me(), oldLeaseEpochCAS)
	}
	if oldVersionCAS > 0 {
		desc += fmt.Sprintf("; if oldVersionCAS == '%v'", oldVersionCAS)
	}
	if oldVersionCAS == CASKeyMustNotExist {
		desc += "; if key does not exist"
	}
	if leaseDur > 0 {
		desc += fmt.Sprintf("; leaseDur='%v' requested for Leasor '%v'", leaseDur, s.name)
	}
	tkt = s.NewTicket(desc, path, key, newval, s.PeerID, s.name, CAS, waitForDur, ctx)
	tkt.OldVal = oldval
	tkt.Vtype = newVtype
	tkt.OldVersionCAS = oldVersionCAS
	tkt.OldLeaseEpochCAS = oldLeaseEpochCAS
	tkt.LeaseAutoDel = leaseAutoDel
	if leaseDur > 0 {
		tkt.LeaseRequestDur = leaseDur
		tkt.Leasor = s.name
	}

	var sessDone <-chan struct{}
	if sess != nil {
		tkt.SessionID = sess.SessionID
		tkt.SessionSerial = sess.SessionSerial
		tkt.MinSessSerialWaiting = sess.MinSessSerialWaiting
		tkt.SessionLastKnownIndex = sess.LastKnownIndex
		//vv("Write set tkt.SessionSerial = %v", tkt.SessionSerial)
		sessDone = sess.ctx.Done()
	}

	select {
	case s.writeReqCh <- tkt:
		// proceed to wait below for txt.done
		//vv("%v CAS submitted on writeReqCh", s.name) // not seen!
	case <-ctx.Done():
		//vv("case <-ctx.Done() 1") // not seen.
		err = ctx.Err()
		return
	case <-sessDone:
		err = sess.ctx.Err()
		//vv("case <-sessDone 1, err='%v'", err) // seen lots. err='context canceled'
		return
	case <-s.Halt.ReqStop.Chan:
		err = ErrTimeOut
		return
	}

	select {
	case <-tkt.Done.Chan:
		err = tkt.Err
		if sess != nil && tkt.AsOfLogIndex > sess.LastKnownIndex {
			sess.LastKnownIndex = tkt.AsOfLogIndex
		}
		if sess != nil && err == nil {
			if tkt.SessionSerial > sess.MinSessSerialWaiting {
				sess.MinSessSerialWaiting = tkt.SessionSerial
			}
		}
		//vv("CAS set err = '%v'", err)
		return
	case <-ctx.Done():
		//vv("case <-ctx.Done() 2") // not seen.
		err = ctx.Err()
		return
	case <-sessDone:
		err = sess.ctx.Err()
		//vv("case <-sessDone 2, err = '%v'", err) // seen lots. err='context canceled'
		return
	case <-s.Halt.ReqStop.Chan:
		err = ErrShutDown
		return
	}
}

// Read a key's value. Setting waitForDur = 0
// means the Read will wait indefinitely for a valid key.
//
// For production use, you may want a non-zero waitForDur
// timeout, if you are able to (and/or don't want to) wait
// for some tail events like the replica recovery
// protocol to finish.
//
// A waitForDur of -1 means try locally, but return
// ErrNotFound quickly if there is nothing here.
//
// The default waitForDur of 0 avoids
// races with writers, and still provides the fastest
// possible local read if the key is valid (not
// being written at the moment).
//
// Read only ever returns a linearizable, replicated value
// when the returned error is nil. Non-nil errors can
// include ErrTimeOut, ErrShutDown, and ErrNotFound, in
// which case val will be undefined but typically nil.
func (s *TubeNode) Read(ctx context.Context, path, key Key, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {

	desc := fmt.Sprintf("read key(%v)", key)
	tkt = s.NewTicket(desc, path, key, nil, s.PeerID, s.name, READ, waitForDur, ctx)
	if sess != nil {
		tkt.SessionID = sess.SessionID
		tkt.SessionSerial = sess.SessionSerial
		tkt.MinSessSerialWaiting = sess.MinSessSerialWaiting
		tkt.SessionLastKnownIndex = sess.LastKnownIndex
	}
	select {
	case s.readReqCh <- tkt:
		// proceed to wait below for txt.Done
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown // ErrTimeOut
		return
	}

	select {
	case <-tkt.Done.Chan: // Read() waits for completion
		err = tkt.Err
		if sess != nil && tkt.AsOfLogIndex > sess.LastKnownIndex {
			sess.LastKnownIndex = tkt.AsOfLogIndex
		}
		if sess != nil && err == nil {
			if tkt.SessionSerial > sess.MinSessSerialWaiting {
				sess.MinSessSerialWaiting = tkt.SessionSerial
			}
		}
		return
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown
		return
	}
}

func (s *TubeNode) ReadKeyRange(ctx context.Context, path, key, keyEndx Key, descend bool, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {

	desc := fmt.Sprintf("read key range [%v, %v) from path '%v' (descend:%v)", key, keyEndx, path, descend)
	tkt = s.NewTicket(desc, path, key, nil, s.PeerID, s.name, READ_KEYRANGE, waitForDur, ctx)
	tkt.KeyEndx = keyEndx
	tkt.ScanDescend = descend
	if sess != nil {
		tkt.SessionID = sess.SessionID
		tkt.SessionSerial = sess.SessionSerial
		tkt.MinSessSerialWaiting = sess.MinSessSerialWaiting
		tkt.SessionLastKnownIndex = sess.LastKnownIndex
	}
	select {
	case s.readReqCh <- tkt:
		// proceed to wait below for txt.Done
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown // ErrTimeOut
		return
	}

	// TODO: we can get stuck here if our tcp
	// connection dropped (e.g. laptop slept and we get
	// here but have not yet realized it), so we
	// need to figure out how to bail early/retry
	// if our request was lost/the network is down...
	// Of course we have the ctx.Done already;
	// which can timeout for clients who want a limited wait.
	select {
	case <-tkt.Done.Chan: // Read() waits for completion
		err = tkt.Err
		if sess != nil && tkt.AsOfLogIndex > sess.LastKnownIndex {
			sess.LastKnownIndex = tkt.AsOfLogIndex
		}
		if sess != nil && err == nil {
			if tkt.SessionSerial > sess.MinSessSerialWaiting {
				sess.MinSessSerialWaiting = tkt.SessionSerial
			}
		}
		return
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown
		return
	}
}

func (s *TubeNode) DeleteKey(ctx context.Context, path, key Key, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {

	desc := fmt.Sprintf("delete key(%v)", key)
	tkt = s.NewTicket(desc, path, key, nil, s.PeerID, s.name, DELETE_KEY, waitForDur, ctx)
	if sess != nil {
		tkt.SessionID = sess.SessionID
		tkt.SessionSerial = sess.SessionSerial
		tkt.MinSessSerialWaiting = sess.MinSessSerialWaiting
		tkt.SessionLastKnownIndex = sess.LastKnownIndex
	}
	select {
	case s.deleteKeyReqCh <- tkt:
		// proceed to wait below for txt.Done
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown // ErrTimeOut
		return
	}

	select {
	case <-tkt.Done.Chan: // DeleteKey() waits for completion
		err = tkt.Err
		if sess != nil && tkt.AsOfLogIndex > sess.LastKnownIndex {
			sess.LastKnownIndex = tkt.AsOfLogIndex
		}
		if sess != nil && err == nil {
			if tkt.SessionSerial > sess.MinSessSerialWaiting {
				sess.MinSessSerialWaiting = tkt.SessionSerial
			}
		}
		return
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown
		return
	}
}

// ShowKeys lists the keys in directory path. Its child directories
// are listed by ListDir.
func (s *TubeNode) ShowKeys(ctx context.Context, path Key, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {
	return s.readDir(ctx, path, "", SHOW_KEYS, fmt.Sprintf("show keys (%v)", path), waitForDur, sess)
}

// ListDir lists the child directories of path, each as a leaf of
// tkt.KeyValRangeScan whose Key is the child's name.
func (s *TubeNode) ListDir(ctx context.Context, path Key, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {
	return s.readDir(ctx, path, "", LIST_DIR, fmt.Sprintf("list directory (%v)", path), waitForDur, sess)
}

// Resolve returns, in tkt.Val, the real path that path names, with
// every link on it followed, the last segment's too, as realpath does.
// tkt.Vtype is VtypeDir for a directory, or VtypeKey for a key. A walker
// that follows links can skip real paths it has visited. See "Resolving
// a path and reading a link" in KEYSPACE.md.
func (s *TubeNode) Resolve(ctx context.Context, path Key, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {
	return s.readDir(ctx, path, "", RESOLVE_PATH, fmt.Sprintf("resolve (%v)", path), waitForDur, sess)
}

// Readlink returns, in tkt.Val, the target of the link name in
// directory path, without following it. Links on path are followed.
// It fails with ErrNotSymlink when name is a key or a directory.
func (s *TubeNode) Readlink(ctx context.Context, path, name Key, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {
	return s.readDir(ctx, path, name, READ_LINK, fmt.Sprintf("readlink (%v) '%v'", path, name), waitForDur, sess)
}

// readDir submits a read of directory path (SHOW_KEYS, LIST_DIR,
// RESOLVE_PATH, or READ_LINK of key) and waits for it.
func (s *TubeNode) readDir(ctx context.Context, path, key Key, op TicketOp, desc string, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {
	tkt = s.NewTicket(desc, path, key, nil, s.PeerID, s.name, op, waitForDur, ctx)
	if sess != nil {
		tkt.SessionID = sess.SessionID
		tkt.SessionSerial = sess.SessionSerial
		tkt.MinSessSerialWaiting = sess.MinSessSerialWaiting
		tkt.SessionLastKnownIndex = sess.LastKnownIndex
	}
	select {
	// SHOW_KEYS, READ_KEYRANGE, and READ use readReqCh.
	case s.readReqCh <- tkt:
		// proceed to wait below for txt.Done
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown // ErrTimeOut
		return
	}

	select {
	case <-tkt.Done.Chan: // readDir waits for completion
		err = tkt.Err
		if sess != nil && tkt.AsOfLogIndex > sess.LastKnownIndex {
			sess.LastKnownIndex = tkt.AsOfLogIndex
		}
		if sess != nil && err == nil {
			if tkt.SessionSerial > sess.MinSessSerialWaiting {
				sess.MinSessSerialWaiting = tkt.SessionSerial
			}
		}
		return
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown
		return
	}
}

// DeleteDir deletes directory path: its keys and the directory itself.
// Unless recursive, it fails if the directory has child directories;
// with recursive it deletes everything below path too. Deleting the root
// ("" or "/") empties it; the root itself always exists. A live lease on
// any key deleted blocks the delete.
func (s *TubeNode) DeleteDir(ctx context.Context, path Key, recursive bool, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {

	desc := fmt.Sprintf("delete directory '%v' (recursive: %v)", path, recursive)
	tkt = s.NewTicket(desc, path, "", nil, s.PeerID, s.name, DELETE_DIR, waitForDur, ctx)
	tkt.Recursive = recursive

	if sess != nil {
		tkt.SessionID = sess.SessionID
		tkt.SessionSerial = sess.SessionSerial
		tkt.MinSessSerialWaiting = sess.MinSessSerialWaiting
		tkt.SessionLastKnownIndex = sess.LastKnownIndex
	}
	select {
	case s.writeReqCh <- tkt:
		// proceed to wait below for txt.Done
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown // ErrTimeOut
		return
	}

	select {
	case <-tkt.Done.Chan: // DeleteDir waits for completion
		err = tkt.Err
		if sess != nil && tkt.AsOfLogIndex > sess.LastKnownIndex {
			sess.LastKnownIndex = tkt.AsOfLogIndex
		}
		if sess != nil && err == nil {
			if tkt.SessionSerial > sess.MinSessSerialWaiting {
				sess.MinSessSerialWaiting = tkt.SessionSerial
			}
		}
		return
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown
		return
	}
}

// called on leader locally to see if lease write would win or just read.
// When we return false we also fill in the current leaf lease info.
func (s *TubeNode) kvstoreWouldWriteLease(tkt *Ticket) (wouldWrite bool) {
	return s.kvstoreWrite(tkt, true, false)
}

// dry => dry run => just return wouldWrite without any action
// except to overwrite Val on wouldWrite=false with the current value;
// thus a failed write becomes a read of the current value. This
// is essential czar/member election mechanism that avoids
// several additional network roundtrips.
//
// testingImmut => if true && dry, do not re-write Val on ticket
// when returning false (for testing). No effect if !dry.
func (s *TubeNode) kvstoreWrite(tkt *Ticket, dry, testingImmut bool) (wouldWrite bool) {

	st := s.state
	if dry {
		if st == nil {
			return true
		}
	} else {
		// wet:
		testingImmut = false // no effect unless dry too.
		if tkt.RaftLogEntryTm.IsZero() {
			panic("tkt.RaftLogEntryTm should not be zero")
		}
	}
	clockDriftBound := tkt.logClockDriftBound()
	if dry {
		clockDriftBound = s.cfg.ClockDriftBound
	}
	tktPath := tkt.Path
	tktKey := tkt.Key
	tktVal := tkt.Val

	if st.KVstore == nil {
		if dry {
			return true
		}
		st.KVstore = newKVStore()
	}

	// A write through a symbolic link writes its target (see
	// "Following links" in KEYSPACE.md). Resolving reads only replicated
	// state, so every replica writes the same row.
	realPath, realKey, err := st.KVstore.ResolveLeaf(tktPath, tktKey)
	if err != nil {
		if dry {
			return true // the logged write reports it
		}
		tkt.Err = err
		return false
	}
	tktPath, tktKey = realPath, realKey

	var leaf *leased.Leaf
	var found bool
	var readErr error
	leaf, readErr = st.KVstore.GetLeaf(tktPath, tktKey, false)
	if readErr == nil {
		found = true
	} else if readErr != ErrKeyNotFound {
		tkt.Err = readErr
		return false
	}

	if !found {
		if dry {
			return true
		}
		leaf = leased.NewLeaf(string(tktKey), append([]byte{}, tktVal...), tkt.Vtype)
		leaf.Leasor = tkt.Leasor
		leaf.LeasorPeerID = tkt.FromID
		leaf.LeaseEpochT0 = tkt.RaftLogEntryTm

		leaf.LeaseUntilTm = tkt.LeaseUntilTm
		leaf.WriteRaftLogIndex = tkt.LogIndex
		leaf.LeaseEpoch = 1
		leaf.Version = 1
		leaf.AutoDelete = tkt.LeaseAutoDel

		tkt.LeaseEpoch = leaf.LeaseEpoch
		tkt.LeaseWriteRaftLogIndex = leaf.WriteRaftLogIndex
		tkt.LeaseEpochT0 = leaf.LeaseEpochT0

		if err := st.KVstore.PutLeaf(tktPath, leaf); err != nil {
			tkt.Err = err
			return false
		}

		//vv("%v wrote key '%v' (no prior key; leasor='%v' until '%v'); KVstore now len=%v; leaf.LeaseEpochT0='%v'", st.name, tktKey, leaf.Leasor, leaf.LeaseUntilTm, st.KVstore.Len(), nice(leaf.LeaseEpochT0))
		return true
	}
	// key already present, so if leased and not leased by Leasor,
	// we must reject the write.

	if !dry && tkt.LogIndex <= leaf.WriteRaftLogIndex {
		// might not be doing much, but here we insist
		// that the sequence of writes follows a RaftIndex
		// that is strictly monotonically increasing.
		tkt.Err = fmt.Errorf(rejectedWritePrefix+" because rejecting tkt with LogIndex <= leaf.WriteRaftLogIndex. TicketID:'%v'; LogIndex='%v'; leaf.WriteRaftLogIndex='%v' (desc: '%v')", tkt.TicketID, tkt.LogIndex, leaf.WriteRaftLogIndex, tkt.Desc)
		if !testingImmut {
			s.writeFailedSetCurrentVal(tkt, leaf, clockDriftBound)
		}
		return false
	}

	if leaf.Leasor == "" || leaf.LeaseUntilTm.IsZero() {
		// no current leasor, just put the write through.
		if dry {
			return true
		}
		leaf.Value = append([]byte{}, tktVal...)
		leaf.Vtype = tkt.Vtype
		leaf.Leasor = tkt.Leasor
		leaf.LeasorPeerID = tkt.FromID
		leaf.LeaseEpochT0 = tkt.RaftLogEntryTm

		leaf.LeaseUntilTm = tkt.LeaseUntilTm
		leaf.WriteRaftLogIndex = tkt.LogIndex
		leaf.LeaseEpoch++
		leaf.Version++
		leaf.AutoDelete = tkt.LeaseAutoDel

		tkt.LeaseEpoch = leaf.LeaseEpoch
		tkt.LeaseWriteRaftLogIndex = leaf.WriteRaftLogIndex

		if err := st.KVstore.PutLeaf(tktPath, leaf); err != nil {
			tkt.Err = err
			return false
		}
		//vv("%v wrote key '%v' (no current lease); KVstore now len=%v", st.name, tktKey, st.KVstore.Len())
		return true
	}
	// INVAR: leaf.Leasor != "" && leaf.LeaseUntilTm > 0
	// prior key and prior lease on key is present.

	// lease end points must be strictly monotically increasing

	now := tkt.RaftLogEntryTm
	if dry && now.IsZero() {
		// the leader's dry run happens before prepOne assigns
		// tkt.RaftLogEntryTm; the local clock stands in for it.
		now = time.Now()
	}
	if tkt.LeaseRequestDur == 0 { // was UntilTm.IsZero() {
		// not extending lease, going to non-leased. skip down.
		//vv("dry tkt.LeaseRequestDur == 0 skip down ")
	} else {
		leaseUntilTm := tkt.LeaseUntilTm
		if dry {
			// faked based on now since tkt.LeaseUntilTm will not be set.
			leaseUntilTm = now.Add(tkt.LeaseRequestDur)
		}
		if lte(leaseUntilTm, leaf.LeaseUntilTm) {
			tkt.Err = fmt.Errorf(rejectedWritePrefix+" because non-increasing LeaseUntilTm rejected. path='%v'; key='%v'; current leasor='%v' (LeasorPeerID: '%v'); leaf.LeaseUntilTm='%v' >= tkt.LeaseUntilTm='%v'; rejecting attempted tkt.Leasor='%v' at now/tkt.RaftLogEntryTm='%v');", tktPath, tktKey, leaf.Leasor, leaf.LeasorPeerID, leaf.LeaseUntilTm.Format(rfc3339NanoNumericTZ0pad), leaseUntilTm.Format(rfc3339NanoNumericTZ0pad), tkt.Leasor, now.Format(rfc3339NanoNumericTZ0pad))
			if !testingImmut {
				s.writeFailedSetCurrentVal(tkt, leaf, clockDriftBound)
			}
			return false
		}

		if leaf.Leasor == tkt.Leasor &&
			leaf.LeasorPeerID == tkt.FromID { // avoid 2 peers with same name confusion.
			if dry {
				return true
			}
			// current leasor extending lease, allow it (expired or not)
			// already set: leaf.Leasor = tkt.Leasor
			leaf.LeasorPeerID = tkt.FromID // allows rebooted leasor to extend, do we want this?
			// leave alone!: leaf.LeaseEpochT0

			leaf.Value = append([]byte{}, tktVal...)
			leaf.Vtype = tkt.Vtype
			leaf.LeaseUntilTm = tkt.LeaseUntilTm
			leaf.WriteRaftLogIndex = tkt.LogIndex
			// leave this the same! no epoch change! leaf.LeaseEpoch
			leaf.Version++
			leaf.AutoDelete = tkt.LeaseAutoDel

			tkt.LeaseEpoch = leaf.LeaseEpoch
			tkt.LeaseWriteRaftLogIndex = leaf.WriteRaftLogIndex
			if err := st.KVstore.PutLeaf(tktPath, leaf); err != nil {
				tkt.Err = err
				return false
			}
			//vv("%v wrote key '%v' extending current lease for '%v'; KVstore now len=%v", st.name, tktKey, tkt.Leasor, st.KVstore.Len())
			return true
		}
	}
	// has prior lease expired?
	// careful: the leaf.LeaseUntilTm could be from the
	// previous leader's clock, and tkt.RaftLogEntryTm could
	// be from current leader's clock, so also
	// include clock drift bound.
	okAfter := leaf.LeaseUntilTm.Add(clockDriftBound)
	// now is tkt.RaftLogEntryTm, or the local clock on a leader dry run.
	expiredDur := now.Sub(okAfter)
	if expiredDur > 0 {
		// prior lease expired, allow write.
		if dry {
			return true
		}
		// overwritten value (old czar) can be useful to expire them quickly.
		// (Performance optimization; not correctness critical since any
		// key range scan between expiry and now might have wiped an expired
		// leaf anyway).
		tkt.PrevLeaseVal = leaf.Value
		tkt.PrevLeaseVtype = leaf.Vtype
		leaf.LeaseRenewalElap = expiredDur

		leaf.Value = append([]byte{}, tktVal...)
		leaf.Vtype = tkt.Vtype
		leaf.Leasor = tkt.Leasor
		leaf.LeasorPeerID = tkt.FromID
		leaf.LeaseEpochT0 = tkt.RaftLogEntryTm

		leaf.LeaseUntilTm = tkt.LeaseUntilTm
		leaf.WriteRaftLogIndex = tkt.LogIndex
		leaf.LeaseEpoch++
		leaf.Version++
		leaf.AutoDelete = tkt.LeaseAutoDel

		tkt.LeaseEpoch = leaf.LeaseEpoch
		tkt.LeaseWriteRaftLogIndex = leaf.WriteRaftLogIndex
		if err := st.KVstore.PutLeaf(tktPath, leaf); err != nil {
			tkt.Err = err
			return false
		}
		//vv("%v wrote key '%v' updating to new leasor; KVstore now len=%v", st.name, tktKey, st.KVstore.Len())
		return true
	}
	// key is already leased by a different leasor, and lease has not expired: reject.
	tkt.Err = fmt.Errorf(rejectedWritePrefix+" to leased key. path='%v'; key='%v'; current leasor='%v'; leasedUntilTm='%v'; LeaseEpoch='%v'; rejecting attempted tkt.Leasor='%v' at now/tkt.RaftLogEntryTm='%v' (left on lease: '%v'); ClockDriftBound='%v'", tktPath, tktKey, leaf.Leasor, leaf.LeaseUntilTm.Format(rfc3339NanoNumericTZ0pad), leaf.LeaseEpoch, tkt.Leasor, now.Format(rfc3339NanoNumericTZ0pad), leaf.LeaseUntilTm.Sub(now), clockDriftBound)

	// to allow simple client czar election (not the
	// raft leader election but an application level
	// election among clients), on rejection of a lease
	// we also reply with the Val/Leasor info so the contendor
	// knows who got here first (and thus is 'elected').
	if !testingImmut {
		s.writeFailedSetCurrentVal(tkt, leaf, clockDriftBound)
	}

	//vv("%v reject write to already leased key '%v' (held by '%v', rejecting '%v'); KVstore now len=%v", st.name, tktKey, leaf.Leasor, tkt.Leasor, st.KVstore.Len())
	return false
}

func (s *TubeNode) writeFailedSetCurrentVal(tkt *Ticket, leaf *leased.Leaf, clockDriftBound time.Duration) {

	// a copy would be safer, but consumes a whole
	// lot of memory when we are just going to
	// send it over the wire anway... just be sure
	// to treat tkt.Val as READ ONLY(!)
	//tkt.Val = leaf.Value
	//tkt.CurValOnFailedWrite = append([]byte{}, leaf.Value...)

	// we treat tkt.Val is immutable to avoid confusion.
	tkt.CurValOnFailedWrite = leaf.Value

	tkt.Vtype = leaf.Vtype
	tkt.Leasor = leaf.Leasor
	tkt.LeasorPeerID = leaf.LeasorPeerID
	tkt.LeaseEpochT0 = leaf.LeaseEpochT0

	// include the clockDriftBound so they can just wait until.
	tkt.LeaseUntilTm = leaf.LeaseUntilTm.Add(clockDriftBound)
	tkt.LeaseEpoch = leaf.LeaseEpoch
	tkt.LeaseWriteRaftLogIndex = leaf.WriteRaftLogIndex
	tkt.VersionRead = leaf.Version
	tkt.LeaseAutoDel = leaf.AutoDelete
}

func (s *TubeNode) doDeleteKey(tkt *Ticket) {
	//vv("%v DELETE_KEY called on %v:%v", s.me(), tkt.Path, tkt.Key)
	if s.state.KVstore == nil {
		return
	}
	var doDelete bool
	var leaf *leased.Leaf
	// A key naming a symbolic link deletes the link, not its target.
	leaf, tkt.Err = s.state.KVStoreReadLeafNoFollow(tkt, tkt.Path, tkt.Key)
	if leaf != nil {
		tkt.Err = leaseBlocksRemoval(tkt, tkt.Path, leaf)
		doDelete = tkt.Err == nil
	}
	if doDelete {
		tkt.Err = s.state.KVstore.DeleteLeaf(tkt.Path, tkt.Key)
		return
	}
	if tkt.Err == ErrKeyNotFound {
		found, err := s.state.KVstore.DeleteLink(tkt.Path, tkt.Key)
		if err != nil {
			tkt.Err = err
		} else if found {
			tkt.Err = nil
		}
	}
}

func (s *TubeNode) doMakeSymlink(tkt *Ticket) {
	if s.state.KVstore == nil {
		s.state.KVstore = newKVStore()
	}
	tkt.Err = s.state.KVstore.MakeSymlink(tkt.Path, tkt.NewPath)
}

func (s *TubeNode) doMakeDir(tkt *Ticket) {
	if s.state.KVstore == nil {
		s.state.KVstore = newKVStore()
	}
	tkt.Err = s.state.KVstore.MakeDir(tkt.Path)
}

// leaseBlocksRemoval applies the DeleteKey lease rule to leaf
// at the ticket's replicated log time: only the leasor may
// remove a key whose lease has not expired.
func leaseBlocksRemoval(tkt *Ticket, dir Key, leaf *leased.Leaf) error {
	if leaf.Leasor == "" || leaf.LeaseUntilTm.IsZero() || leaf.Leasor == tkt.Leasor ||
		tkt.RaftLogEntryTm.After(leaf.LeaseUntilTm.Add(tkt.logClockDriftBound())) {
		return nil
	}
	return fmt.Errorf("prior lease on key is not expired. path='%v'; key='%v'; Leasor='%v'; LeaseUntilTm='%v'", dir, leaf.Key, leaf.Leasor, nice(leaf.LeaseUntilTm))
}

// dirLeaseBlocksRemoval reports the first key in directory tkt.Path,
// or with recursive anywhere below it, whose live lease forbids
// deleting or moving the directory.
func (s *TubeNode) dirLeaseBlocksRemoval(tkt *Ticket, recursive bool) error {
	leaves, err := s.state.KVstore.subtreeLeaves(tkt.Path, recursive)
	if err != nil {
		return err
	}
	for _, pl := range leaves {
		if err := leaseBlocksRemoval(tkt, pl.dir.Text(), pl.leaf); err != nil {
			return err
		}
	}
	return nil
}

func (s *TubeNode) doDeleteDir(tkt *Ticket) {
	//vv("%v doDeleteDir called on %v", s.me(), tkt.Path)
	if s.state.KVstore == nil {
		return // noop
	}
	if tkt.Err = s.dirLeaseBlocksRemoval(tkt, tkt.Recursive); tkt.Err != nil {
		return
	}
	tkt.Err = s.state.KVstore.DeleteDir(tkt.Path, tkt.Recursive)
}

func (s *TubeNode) doMoveDir(tkt *Ticket) {
	//vv("%v doMoveDir called on %v:%v", s.me(), tkt.Path, tkt.NewPath)
	if s.state.KVstore == nil {
		tkt.Err = ErrKeyNotFound
		return
	}
	if tkt.Err = s.dirLeaseBlocksRemoval(tkt, true); tkt.Err != nil {
		return
	}
	tkt.Err = s.state.KVstore.MoveDir(tkt.Path, tkt.NewPath)
}

func (s *TubeNode) doListDir(tkt *Ticket) {
	if s.state.KVstore == nil {
		tkt.Err = ErrKeyNotFound
		return
	}
	tkt.KeyValRangeScan, tkt.Err = s.state.KVstore.ListDir(tkt.Path)
}

func (s *TubeNode) doResolvePath(tkt *Ticket) {
	if s.state.KVstore == nil {
		tkt.Err = ErrKeyNotFound
		return
	}
	var real Key
	real, tkt.Vtype, tkt.Err = s.state.KVstore.Resolve(tkt.Path)
	tkt.Val = Val(real)
}

func (s *TubeNode) doReadLink(tkt *Ticket) {
	if s.state.KVstore == nil {
		tkt.Err = ErrKeyNotFound
		return
	}
	target, err := s.state.KVstore.Readlink(tkt.Path, tkt.Key)
	tkt.Err = err
	if err == nil {
		tkt.Val, tkt.Vtype = Val(target), VtypeSymlink
	}
}

// MoveDir moves directory path, with everything below it, to newPath,
// making newPath's missing ancestors. newPath must not exist and must not
// lie inside path. A live lease on any key below path blocks the move.
func (s *TubeNode) MoveDir(ctx context.Context, path, newPath Key, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {
	desc := fmt.Sprintf("move directory '%v' -> '%v'", path, newPath)
	tkt = s.NewTicket(desc, path, "", nil, s.PeerID, s.name, MOVE_DIR, waitForDur, ctx)
	tkt.NewPath = newPath
	if sess != nil {
		tkt.SessionID = sess.SessionID
		tkt.SessionSerial = sess.SessionSerial
		tkt.MinSessSerialWaiting = sess.MinSessSerialWaiting
		tkt.SessionLastKnownIndex = sess.LastKnownIndex
	}
	select {
	case s.writeReqCh <- tkt:
		// proceed to wait below for txt.Done
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown // ErrTimeOut
		return
	}

	select {
	case <-tkt.Done.Chan: // MoveDir waits for completion
		err = tkt.Err
		if sess != nil && tkt.AsOfLogIndex > sess.LastKnownIndex {
			sess.LastKnownIndex = tkt.AsOfLogIndex
		}
		if sess != nil && err == nil {
			if tkt.SessionSerial > sess.MinSessSerialWaiting {
				sess.MinSessSerialWaiting = tkt.SessionSerial
			}
		}
		return
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown
		return
	}
}

// MakeDir makes directory path and any missing ancestors (mkdir -p).
// It succeeds if the directory exists already.
func (s *TubeNode) MakeDir(ctx context.Context, path Key, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {

	desc := fmt.Sprintf("make directory '%v'", path)
	tkt = s.NewTicket(desc, path, "", nil, s.PeerID, s.name, MAKE_DIR, waitForDur, ctx)
	if sess != nil {
		tkt.SessionID = sess.SessionID
		tkt.SessionSerial = sess.SessionSerial
		tkt.MinSessSerialWaiting = sess.MinSessSerialWaiting
		tkt.SessionLastKnownIndex = sess.LastKnownIndex
	}
	select {
	case s.writeReqCh <- tkt:
		// proceed to wait below for txt.Done
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown // ErrTimeOut
		return
	}

	select {
	case <-tkt.Done.Chan: // MakeDir waits for completion
		err = tkt.Err
		if sess != nil && tkt.AsOfLogIndex > sess.LastKnownIndex {
			sess.LastKnownIndex = tkt.AsOfLogIndex
		}
		if sess != nil && err == nil {
			if tkt.SessionSerial > sess.MinSessSerialWaiting {
				sess.MinSessSerialWaiting = tkt.SessionSerial
			}
		}
		return
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown
		return
	}
}

// Symlink makes a symbolic link at path link, pointing at path target
// (ln -s target link). link's last segment is the link's name; missing
// directories before it are made. target is absolute and need not
// exist. It fails with ErrNameInUse if the name holds a key, a link or a
// directory already.
func (s *TubeNode) Symlink(ctx context.Context, target, link Key, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {

	desc := fmt.Sprintf("make symbolic link '%v' -> '%v'", link, target)
	tkt = s.NewTicket(desc, link, "", nil, s.PeerID, s.name, MAKE_SYMLINK, waitForDur, ctx)
	tkt.NewPath = target
	if sess != nil {
		tkt.SessionID = sess.SessionID
		tkt.SessionSerial = sess.SessionSerial
		tkt.MinSessSerialWaiting = sess.MinSessSerialWaiting
		tkt.SessionLastKnownIndex = sess.LastKnownIndex
	}
	select {
	case s.writeReqCh <- tkt:
		// proceed to wait below for txt.Done
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown // ErrTimeOut
		return
	}

	select {
	case <-tkt.Done.Chan: // Symlink waits for completion
		err = tkt.Err
		if sess != nil && tkt.AsOfLogIndex > sess.LastKnownIndex {
			sess.LastKnownIndex = tkt.AsOfLogIndex
		}
		if sess != nil && err == nil {
			if tkt.SessionSerial > sess.MinSessSerialWaiting {
				sess.MinSessSerialWaiting = tkt.SessionSerial
			}
		}
		return
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown
		return
	}
}

func (s *TubeNode) doShowKeys(tkt *Ticket) {
	if s.state.KVstore == nil {
		tkt.Err = ErrKeyNotFound
		return
	}
	tkt.KeyValRangeScan, tkt.Err = s.state.KVstore.ShowKeys(tkt.Path)
}

// CAS is also known as Compare and Swap.
//
// There are three types of CAS available. They
// are checked in this order, and if one
// is specified the others are ignored. First we check for
// oldVersionCAS, then oldLeaseEpochCAS, the simple oldval based CAS.
//
// oldVersionCAS == CASKeyMustNotExist (-1) is a create-only CAS: it
// writes only if the key is absent.
//
// A zero in oldVersionCAS or a zero in oldLeaseEpochCAS
// means that they are inactive. In inactive oldval is
// passed with len(oldval) == 0.
//
// For example, if oldLeaseEpochCAS is specified, the oldval
// will never be examined during the compare-and-swap; and
// the oldVersionCAS must be nil for oldLeaseEpochCAS to be
// checked at all.
//
// If all three are not specified (oldVersion=0, and oldLeaseEpochCAS=0,
// and oldval=nil), then the CAS is equivalent to a Write.
// The leasing operations are still applied as usual for a Write.
//
// If ctx is nill we will use s.ctx instead.
func (s *Session) CAS(ctx context.Context, path, key Key, oldVal, newVal Val, waitForDur time.Duration, newVtype string, leaseDur time.Duration, leaseAutoDel bool, oldVersionCAS, oldLeaseEpochCAS int64) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.Write: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx

		if s.ctx.Err() != nil {
			vv("%v: Session.CAS sees already cancelled Session.ctx, bailing early", s.cli.name) // not seen.
			err = ErrNeedNewSession
			return
		}
	} else {
		if ctx.Err() != nil {
			//vv("%v: Session.CAS sees already cancelled ctx, bailing early", s.cli.name) // not seen.
			err = ErrNeedNewSession
			return
		}
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.CAS(ctx, path, key, oldVal, newVal, waitForDur, s, newVtype, leaseDur, leaseAutoDel, oldVersionCAS, oldLeaseEpochCAS)
}

// if ctx is nill we will use s.ctx
func (s *Session) Write(ctx context.Context, path, key Key, val Val, waitForDur time.Duration, vtype string, leaseDur time.Duration, leaseAutoDel bool) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.Write: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	//vv("submitting write with s.SessionSerial = %v", s.SessionSerial)
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.Write(ctx, path, key, val, waitForDur, s, vtype, leaseDur, leaseAutoDel)
}

func (s *Session) MoveDir(ctx context.Context, path, newPath Key, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.MoveDir: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.MoveDir(ctx, path, newPath, waitForDur, s)
}

func (s *Session) MakeDir(ctx context.Context, path Key, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.MakeDir: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.MakeDir(ctx, path, waitForDur, s)
}

func (s *Session) Symlink(ctx context.Context, target, link Key, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.Symlink: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.Symlink(ctx, target, link, waitForDur, s)
}

func (s *Session) DeleteDir(ctx context.Context, path Key, recursive bool, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.DeleteDir: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.DeleteDir(ctx, path, recursive, waitForDur, s)
}

// if ctx is nill we will use s.ctx
func (s *Session) Read(ctx context.Context, path, key Key, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.Read: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.Read(ctx, path, key, waitForDur, s)
}

// if ctx is nill we will use s.ctx
func (s *Session) DeleteKey(ctx context.Context, path, key Key, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.DeleteKey: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.DeleteKey(ctx, path, key, waitForDur, s)
}

// ShowKeys lists the keys of directory path.
// if ctx is nill we will use s.ctx
func (s *Session) ShowKeys(ctx context.Context, path Key, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.ShowKeys: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.ShowKeys(ctx, path, waitForDur, s)
}

// ListDir lists the child directories of path.
// if ctx is nill we will use s.ctx
func (s *Session) ListDir(ctx context.Context, path Key, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.ListDir: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.ListDir(ctx, path, waitForDur, s)
}

// Resolve returns, in tkt.Val, the real path that path names, with
// every link followed; tkt.Vtype is VtypeDir or VtypeKey.
// if ctx is nil we will use s.ctx
func (s *Session) Resolve(ctx context.Context, path Key, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.Resolve: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.Resolve(ctx, path, waitForDur, s)
}

// Readlink returns, in tkt.Val, the target of the link name in
// directory path, without following it.
// if ctx is nil we will use s.ctx
func (s *Session) Readlink(ctx context.Context, path, name Key, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.Readlink: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.Readlink(ctx, path, name, waitForDur, s)
}

func (s *Session) ReadKeyRange(ctx context.Context, path, key, keyEndx Key, descend bool, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.ReadKeyRange: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.ReadKeyRange(ctx, path, key, keyEndx, descend, waitForDur, s)
}

func (s *Session) ReadPrefixRange(ctx context.Context, path, prefix Key, descend bool, waitForDur time.Duration) (tkt *Ticket, err error) {
	if s.cli == nil {
		return nil, fmt.Errorf("error in Session.ReadPrefixRange: cli is nil, Session.Errs='%v'", s.Errs)
	}
	if ctx == nil {
		ctx = s.ctx
	}
	if err = s.prepareCommand(ctx); err != nil {
		return nil, err
	}
	s.SessionSerial++
	return s.cli.ReadPrefixRange(ctx, path, prefix, descend, waitForDur, s)
}

func (s *TubeNode) ReadPrefixRange(ctx context.Context, path, prefix Key, descend bool, waitForDur time.Duration, sess *Session) (tkt *Ticket, err error) {

	desc := fmt.Sprintf("read prefix('%v') range from path '%v' (descend:%v)", prefix, path, descend)
	tkt = s.NewTicket(desc, path, prefix, nil, s.PeerID, s.name, READ_PREFIX_RANGE, waitForDur, ctx)
	tkt.ScanDescend = descend
	if sess != nil {
		tkt.SessionID = sess.SessionID
		tkt.SessionSerial = sess.SessionSerial
		tkt.MinSessSerialWaiting = sess.MinSessSerialWaiting
		tkt.SessionLastKnownIndex = sess.LastKnownIndex
	}
	select {
	case s.readReqCh <- tkt:
		// proceed to wait below for txt.Done
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown // ErrTimeOut
		return
	}

	// TODO: we can get stuck here if our tcp
	// connection dropped (e.g. laptop slept and we get
	// here but have not yet realized it), so we
	// need to figure out how to bail early/retry
	// if our request was lost/the network is down...
	// Of course we have the ctx.Done already;
	// which can timeout for clients who want a limited wait.
	select {
	case <-tkt.Done.Chan: // Read() waits for completion
		err = tkt.Err
		if sess != nil && tkt.AsOfLogIndex > sess.LastKnownIndex {
			sess.LastKnownIndex = tkt.AsOfLogIndex
		}
		if sess != nil && err == nil {
			if tkt.SessionSerial > sess.MinSessSerialWaiting {
				sess.MinSessSerialWaiting = tkt.SessionSerial
			}
		}
		return
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-s.Halt.ReqStop.Chan:
		tkt = nil
		err = ErrShutDown
		return
	}
}
