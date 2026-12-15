// Package storesync carries a replica's store directory to another member
// with jsync, called through its Go API. Files are compared in chunks and
// only the chunks that differ cross the network, so a node that restarts on
// a store that is nearly current is caught up for the cost of what it missed.
//
// ZeusDB and Hermes use it the same way. The member that needs the directory
// (the taker) asks, over its own protocol, a member that holds it (the
// giver). The giver makes its directory a complete and still image, calls
// Push, and tells the taker when it is done. jsync brings the destination
// directory up to date one file at a time: it compares the file there with
// the giver's, writes the new version beside it, and renames that over it.
// The directory as a whole is in between until the push is complete, so the
// destination is never the taker's store but a staging directory beside it;
// see Stage.
package storesync

import (
	"context"
	"errors"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/glycerine/idem"
	rpc "github.com/glycerine/rpc_hybrid"
	"github.com/glycerine/rpc_hybrid/jsync"
)

// Timeout bounds one directory push. It is long because the first copy of a
// large store is long; a push that stops making progress ends with the
// connection.
const Timeout = 6 * time.Hour

// ErrRefused is returned to a pusher that the taker's gate does not admit.
var ErrRefused = errors.New("store directory push refused")

// Gate admits jsync circuits only from the one service a taker has asked for
// its directory, and only while it waits for it. jsync writes where the
// pushing side says, so nobody else may push.
//
// Shutting the gate also ends what it let in: the taker that served a push
// writes into the destination directory, and a push can end on the giver
// (cancelled, failed, timed out) before the taker on this node has seen it
// end. A taker that went on would change the directory under whatever the
// node does next with it: the next push into it walks it, Commit makes it
// the store, Discard removes it.
type Gate struct {
	mu       sync.Mutex
	from     string
	circuits map[*rpc.Circuit]struct{}       // admitted since the gate last shut
	services map[*jsync.SyncService]struct{} // one per start of Listen
	handing  sync.WaitGroup                  // admitted circuits not yet handed to jsync
}

// Expect opens the gate to circuits from the peer service named service, or
// shuts it when service is empty. Whenever it shuts the gate, or turns it to
// another service, it first ends the circuits the gate admitted and waits
// for jsync's work on them to stop, so that a destination directory is no
// longer written to once Expect returns.
func (g *Gate) Expect(service string) {
	g.mu.Lock()
	if g.from == service {
		g.mu.Unlock()
		return
	}
	g.from = service
	ending := g.circuits
	g.circuits = nil
	services := make([]*jsync.SyncService, 0, len(g.services))
	for svc := range g.services {
		services = append(services, svc)
	}
	g.mu.Unlock()
	if len(ending) == 0 {
		return
	}
	for c := range ending {
		c.Close(ErrGateShut)
	}
	// Every circuit admitted before the gate turned is handed to jsync
	// (and counted in its Wait) or dropped once this returns.
	g.handing.Wait()
	for _, svc := range services {
		if !svc.Wait(pushJoinTimeout) {
			log.Printf("storesync: the jsync work on circuits from %q did not stop within %v of the gate shutting", service, pushJoinTimeout)
		}
	}
}

// ErrGateShut ends a circuit that a gate admitted, when the gate shuts.
var ErrGateShut = errors.New("store directory gate shut")

// admit reports whether the gate admits the circuit c and, if it does,
// counts it as being handed to jsync: the caller calls g.handing.Done
// when it has handed c over, or given up.
func (g *Gate) admit(c *rpc.Circuit) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.from == "" || c.RemoteServiceName != g.from {
		return false
	}
	if g.circuits == nil {
		g.circuits = make(map[*rpc.Circuit]struct{})
	}
	g.circuits[c] = struct{}{}
	g.handing.Add(1)
	return true
}

func (g *Gate) serving(svc *jsync.SyncService, on bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !on {
		delete(g.services, svc)
		return
	}
	if g.services == nil {
		g.services = make(map[*jsync.SyncService]struct{})
	}
	g.services[svc] = struct{}{}
}

var aliasOps sync.Once

// Listen registers the taking side of jsync on srv under the peer service
// name service. Circuits that gate does not admit are closed.
func Listen(srv *rpc.Server, service string, gate *Gate) error {
	aliasOps.Do(jsync.AliasRsyncOps)
	return srv.RegisterPeerServiceFunc(service, func(myPeer *rpc.LocalPeer, ctx context.Context, incoming <-chan *rpc.Circuit) error {
		// One jsync service per start: it is finished when it returns.
		svc := jsync.NewSyncService(make(chan *jsync.RequestToSyncPath))
		svc.U = srv
		svc.ServiceName = service
		gate.serving(svc, true)
		defer func() {
			// The transfers outlive Start; a gate shutting must still wait
			// for them, so the service leaves the gate only after they end.
			svc.Wait(pushJoinTimeout)
			gate.serving(svc, false)
		}()
		admitted := make(chan *rpc.Circuit)
		go func() {
			for {
				select {
				case c := <-incoming:
					if c == nil {
						return
					}
					if !gate.admit(c) {
						c.Close(ErrRefused)
						continue
					}
					// Admit counts c's work in svc.Wait before it hands
					// c over, so a gate shutting after this cannot miss it.
					handed := svc.Admit(c, admitted, ctx.Done())
					gate.handing.Done()
					if !handed {
						return
					}
				case <-ctx.Done():
					return
				case <-myPeer.Halt.ReqStop.Chan:
					return
				}
			}
		}()
		return svc.Start(myPeer, ctx, admitted)
	})
}

// pushJoinTimeout bounds how long a push waits, as it returns, for
// jsync's transfer goroutines to stop.
var pushJoinTimeout = time.Minute

// Push sends the directory from to the directory to on the node whose server
// is at addr and whose taking side listens as remoteService. It dials a
// client of its own, configured like srv, and presents itself as
// localService, which is what the taker's gate has to expect. It returns the
// bytes that crossed the network.
//
// The contents of every file are compared (jsync's IgnoreTimes). Database
// files are rewritten in place: two of them can differ and still agree in
// size and modification time.
func Push(ctx context.Context, srv *rpc.Server, baseServerName, localService, remoteService, addr, from, to string) (int64, error) {
	return push(ctx, srv, baseServerName, localService, remoteService, addr, from, to, "")
}

// push is Push, leaving out the paths under from that match the Go regular
// expression ignore (jsync's GiverIgnorePathsRegex); none if it is empty.
func push(ctx context.Context, srv *rpc.Server, baseServerName, localService, remoteService, addr, from, to, ignore string) (int64, error) {
	endpoint, err := url.Parse(addr)
	if err != nil || endpoint.Host == "" {
		return 0, errors.New("invalid address for a store directory push")
	}
	aliasOps.Do(jsync.AliasRsyncOps)
	cfg := *srv.GetConfig()
	cfg.BaseServerName = baseServerName
	cfg.BaseServerAddr = srv.LocalNetAddr().String()
	cfg.ClientDialToHostPort = endpoint.Host
	cfg.ConnectTimeout = time.Second
	cli, err := rpc.NewClient(localService+"-"+rpc.NewCallID("push"), &cfg)
	if err != nil {
		return 0, err
	}
	defer cli.Close()
	if err = cli.StartWithCtx(ctx); err != nil {
		return 0, err
	}
	reqs := make(chan *jsync.RequestToSyncPath)
	svc := jsync.NewSyncService(reqs)
	svc.U = cli
	svc.ServiceName = localService
	// Runs after local.Close (deferred below, so it runs first) has
	// cancelled the transfer: the push does not return while jsync's
	// giver still reads from, because the caller removes from next (a
	// cancelled push's copy view was removed under a giver still
	// chunking it, which panicked the process).
	defer func() {
		if !svc.Wait(pushJoinTimeout) {
			log.Printf("storesync: push of %s: jsync transfers still running after %v", from, pushJoinTimeout)
		}
	}()
	if err = cli.RegisterPeerServiceFunc(localService, svc.Start); err != nil {
		return 0, err
	}
	local, err := cli.StartLocalPeer(ctx, localService, "", nil, localService+"-"+rpc.NewCallID("push"), false)
	if err != nil {
		return 0, err
	}
	defer local.Close()
	req := &jsync.RequestToSyncPath{
		GiverPath: from, TakerPath: to, GiverIsDir: true, TakerIsDir: true, RemoteTakes: true,
		IgnoreTimes:             true,
		GiverIgnorePathsRegex:   ignore,
		Done:                    idem.NewIdemCloseChan(),
		ToRemotePeerServiceName: remoteService,
		ToRemoteNetAddr:         cli.RemoteAddr(),
		SyncFromHostname:        rpc.Hostname,
		SyncFromHostCID:         rpc.HostCID,
		GiverDirAbs:             filepath.Dir(from),
		UpdateProgress:          make(chan *jsync.ProgressUpdate, 100),
	}
	select {
	case reqs <- req:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-svc.Halt.ReqStop.Chan:
		return 0, errors.New("store directory push could not start")
	}
	for {
		select {
		case <-req.UpdateProgress:
		case <-req.Done.Chan:
			if req.Errs != "" {
				return 0, errors.New(req.Errs)
			}
			return req.BytesSent, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-svc.Halt.ReqStop.Chan:
			return 0, errors.New("store directory push ended early")
		}
	}
}

// lockFileRegex matches a lock file: one whose name ends in .lock, in
// either case. A store directory holds two, the data plane's own
// (hermes.lock, zeusdb.lock) and YogaDB's FLEXDB.LOCK.
const lockFileRegex = `(?i)\.lock$`

var lockFile = regexp.MustCompile(lockFileRegex)

// isLockFile reports whether the file at path is a lock file (lockFileRegex).
func isLockFile(path string) bool {
	return lockFile.MatchString(path)
}

// PushStore sends a store directory as Push does, without its lock files
// (isLockFile). A member gives its store directory with this.
//
// A lock file is not data, and it must not be read by the process that
// holds the lock on it. The locks are fcntl locks (vfs.FS.Lock), and a
// process loses such a lock on a file the moment it closes any descriptor
// for that file, whichever descriptor took the lock. jsync opens and closes
// every file it pushes. A member that pushed its lock file would go on
// without the lock, and a second process could open its store.
//
// So jsync is told to leave the lock files out (GiverIgnorePathsRegex): the
// giver does not list them, so it never opens them, and the taker keeps its
// own. The store is not written to while it is pushed; its giver has closed
// its database. The node that is given the directory puts a lock file of its
// own there.
func PushStore(ctx context.Context, srv *rpc.Server, baseServerName, localService, remoteService, addr, from, to string) (int64, error) {
	return push(ctx, srv, baseServerName, localService, remoteService, addr, filepath.Clean(from), to, lockFileRegex)
}

// A push must never write into the taker's store. jsync replaces a
// directory's files one by one, so a push that stops halfway leaves a mixture
// of two stores, and the taker's request can fail while the push goes on. So
// the taker does not hand out its store directory. It stages a directory
// beside it that holds the same files, has the push rewrite that, and
// exchanges the two only once it has been told the push is complete. Until
// then its store is whole; a push that outlives its taker's patience writes
// to a directory nobody uses.
//
// Staging does not copy the store. Each file gets a second name in the
// staging directory: a hard link, or a copy-on-write clone on macOS, where
// hard links are slow. A YogaDB store is a directory of a few files whatever
// its size, so that is a few of them per take.

const stagingMark, previousMark = ".sync-", ".prev-"

// Stage makes a directory beside dir holding a second name for each of dir's
// files (stageFile), and returns its path. jsync compares against these, so
// only what differs from the store is sent. dir is not changed by a push
// into the staging directory: jsync writes a new file and renames it over
// the old name; it does not write in place.
//
// If the node pre-copied a member's directory before it joined (precopy.go),
// the staging directory starts as the pre-copy instead: that is the newer of
// the two, and what the push then sends is what changed since.
func Stage(dir string) (string, error) {
	dir = filepath.Clean(dir)
	staging := dir + stagingMark + rpc.NewCryRandSuffix()
	if err := os.Mkdir(staging, 0700); err != nil {
		return "", err
	}
	basis := dir
	if pre := precopyBasis(dir); pre != "" {
		basis = pre
	}
	if err := linkTree(basis, staging); err != nil {
		os.RemoveAll(staging)
		return "", err
	}
	return staging, nil
}

// Commit makes staging, which a completed push has turned into the giver's
// directory, the store at dir, and removes what dir held and the pre-copy,
// which has served.
func Commit(dir, staging string) error {
	dir = filepath.Clean(dir)
	previous := dir + previousMark + rpc.NewCryRandSuffix()
	if err := os.Rename(dir, previous); err != nil {
		return err
	}
	if err := os.Rename(staging, dir); err != nil {
		_ = os.Rename(previous, dir)
		return err
	}
	if err := os.RemoveAll(previous); err != nil {
		return err
	}
	return DropPrecopy(dir)
}

// Discard removes a staging directory whose push did not complete, and what
// jsync left beside it.
func Discard(staging string) {
	if staging == "" {
		return
	}
	os.RemoveAll(staging)
	if beside, err := filepath.Glob(filepath.Clean(staging) + ".*"); err == nil {
		for _, path := range beside {
			os.RemoveAll(path)
		}
	}
}

// Clean runs before a store at dir is opened. It removes what an earlier
// process left beside it: staging directories, the scratch directory of a
// pre-copy that it was giving, and, if that process stopped in the middle of
// Commit, it puts the previous store back. A pre-copy is left: the node made
// it to join with.
func Clean(dir string) error {
	dir = filepath.Clean(dir)
	siblings, err := filepath.Glob(dir + ".*")
	if err != nil {
		return err
	}
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		for _, path := range siblings {
			if strings.HasPrefix(path, dir+previousMark) {
				if err := os.Rename(path, dir); err != nil {
					return err
				}
				break
			}
		}
	}
	for _, path := range siblings {
		if strings.HasPrefix(path, dir+stagingMark) || strings.HasPrefix(path, dir+previousMark) ||
			strings.HasPrefix(path, dir+snapshotMark) {
			if _, err := os.Stat(path); err == nil {
				if err := os.RemoveAll(path); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
