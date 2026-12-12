package brief

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/glycerine/rpc_hybrid/tube"
)

// TubeControlPlane stores Brief's control-plane records in Tube's
// replicated key-value store. Only placement, catalog, membership-derived
// records and the controller lease go here; documents never do.
//
// Versions are Tube leaf versions: a create makes version 1 and every
// write adds one, so a successful CAS from version v yields v+1.
type TubeControlPlane struct {
	cli    *tube.TubeNode
	prefix string // prepended to every table name (one Brief cluster per prefix)
}

// NewTubeControlPlane uses cli (a Tube client or replica node) for every
// request. tablePrefix namespaces the tables, e.g. "brief-prod-".
func NewTubeControlPlane(cli *tube.TubeNode, tablePrefix string) *TubeControlPlane {
	return &TubeControlPlane{cli: cli, prefix: tablePrefix}
}

func (t *TubeControlPlane) table(name string) tube.Key { return tube.Key(t.prefix + name) }

func isKeyNotFound(err error) bool {
	return err != nil && (errors.Is(err, tube.ErrKeyNotFound) || err.Error() == tube.ErrKeyNotFound.Error())
}

func isRejected(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "rejected write")
}

// classify maps Tube errors onto the ControlPlane error contract.
func classify(ctx context.Context, err error) error {
	switch {
	case err == nil:
		return nil
	case isKeyNotFound(err):
		return ErrNotFound
	case isRejected(err):
		return fmt.Errorf("%w: %v", ErrCASConflict, err)
	case ctx.Err() != nil:
		return ctx.Err()
	}
	return fmt.Errorf("%w: tube: %v", ErrUnavailable, err)
}

func tktErr(tkt *tube.Ticket, err error) error {
	if err == nil && tkt != nil && tkt.Err != nil {
		return tkt.Err
	}
	return err
}

func (t *TubeControlPlane) Get(ctx context.Context, table, key string) (Versioned, error) {
	tkt, err := t.cli.Read(ctx, t.table(table), tube.Key(key), 0, nil)
	if err = classify(ctx, tktErr(tkt, err)); err != nil {
		return Versioned{}, err
	}
	return Versioned{Key: key, Val: append([]byte(nil), tkt.Val...), Version: tkt.VersionRead}, nil
}

func (t *TubeControlPlane) CAS(ctx context.Context, table, key string, oldVersion int64, val []byte) (int64, error) {
	if oldVersion < 0 {
		return 0, fmt.Errorf("%w: negative version", ErrInvalid)
	}
	want := oldVersion
	if want == 0 {
		want = tube.CASKeyMustNotExist
	}
	tkt, err := t.cli.CAS(ctx, t.table(table), tube.Key(key), nil, tube.Val(append([]byte(nil), val...)), 0, nil, "", 0, false, want, 0)
	err = classify(ctx, tktErr(tkt, err))
	if errors.Is(err, ErrNotFound) {
		return 0, fmt.Errorf("%w: key %s/%s is absent", ErrCASConflict, table, key)
	}
	if err != nil {
		return 0, err
	}
	if tkt != nil && !tkt.CASwapped {
		return 0, fmt.Errorf("%w: not swapped", ErrCASConflict)
	}
	return oldVersion + 1, nil
}

// Delete removes key if it is at oldVersion. Tube's delete is not
// conditional, so this reads the version first; Brief never moves a record
// out of a state it deletes in (catalog "deleting", shard maps of deleted
// indexes), so no writer races the read-then-delete.
func (t *TubeControlPlane) Delete(ctx context.Context, table, key string, oldVersion int64) error {
	cur, err := t.Get(ctx, table, key)
	if err != nil {
		return err
	}
	if cur.Version != oldVersion {
		return fmt.Errorf("%w: delete at version %d, key is at %d", ErrCASConflict, oldVersion, cur.Version)
	}
	tkt, err := t.cli.DeleteKey(ctx, t.table(table), tube.Key(key), 0, nil)
	return classify(ctx, tktErr(tkt, err))
}

func (t *TubeControlPlane) List(ctx context.Context, table string) ([]Versioned, error) {
	return t.listRange(ctx, table, "", "")
}

func (t *TubeControlPlane) ListPrefix(ctx context.Context, table, prefix string) ([]Versioned, error) {
	return t.listRange(ctx, table, prefix, prefixEnd(prefix))
}

// listRange lists the keys in [from, to) ("": unbounded).
func (t *TubeControlPlane) listRange(ctx context.Context, table, from, to string) ([]Versioned, error) {
	tkt, err := t.cli.ReadKeyRange(ctx, t.table(table), tube.Key(from), tube.Key(to), false, 0, nil)
	err = classify(ctx, tktErr(tkt, err))
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []Versioned
	if tkt.KeyValRangeScan != nil {
		for _, lf := range tkt.KeyValRangeScan.Leafz {
			out = append(out, Versioned{Key: lf.Key, Val: append([]byte(nil), lf.Value...), Version: lf.Version})
		}
	}
	return out, nil
}

var _ ControlPlane = (*TubeControlPlane)(nil)
