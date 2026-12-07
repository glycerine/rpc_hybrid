package brief

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strconv"
	"sync"
	"time"
)

// The report scheduler: Brief's stand-in for the job-scheduler plugin,
// private to the reports engine. A definition is a job when isEnabled is
// true and its trigger is a CronSchedule or IntervalSchedule (the plugin's
// ReportDefinitionDetails.isEnabled). Each pass finds, per job, the latest
// fire time in (last run or last update, now] and, if there is one, stores
// the instance ReportDefinitionJobRunner stores: status Success, time range
// [fire time - format.duration, fire time], the definition embedded.
// Missed fire times are not caught up one by one: like job-scheduler,
// which reschedules from the present, a pass runs a job at most once.
//
// The instance's id is derived from the definition's id and the fire
// time, and it is stored with _create, so two runners (two nodes, or a
// runner that restarted and forgot its last runs) store one instance per
// fire time.
//
// Interval fire times are start_time + k*period (+ schedule_delay), as
// job-scheduler's IntervalSchedule computes them; cron fire times are
// those of the 5-field expression in its timezone (+ schedule_delay).
// Nothing is delivered: see os_reports.go.

// reportsJobInterval is how often the runner passes.
var reportsJobInterval = time.Second

type reportsRT struct {
	pass   sync.Mutex // one pass at a time
	mu     sync.Mutex
	offset time.Duration    // the test clock's advance
	manual bool             // tests: only reportsTick runs passes
	last   map[string]int64 // definition id -> its last fire time run, epoch ms
	stamp  int64            // the last update stamp handed out, epoch ms
}

var reportsRTs sync.Map // *esAPI -> *reportsRT

func reportsRuntime(a *esAPI) *reportsRT {
	v, _ := reportsRTs.LoadOrStore(a, &reportsRT{last: map[string]int64{}})
	return v.(*reportsRT)
}

// reportsNow is the reports engine's clock.
func reportsNow(a *esAPI) time.Time {
	rt := reportsRuntime(a)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return time.Now().Add(rt.offset)
}

// reportsStamp is the time to record as a document's lastUpdatedTimeMs
// (and createdTimeMs): the reports clock, but strictly after every stamp
// handed out before, so lists sorted by update time keep the order of the
// writes even when the clock stands still between them (two requests in
// one millisecond; a synctest bubble), as OpenSearch's moving clock does.
func reportsStamp(a *esAPI) int64 {
	rt := reportsRuntime(a)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.stamp = max(time.Now().Add(rt.offset).UnixMilli(), rt.stamp+1)
	return rt.stamp
}

// reportsAdvance moves a's reports clock forward by d (tests).
func reportsAdvance(a *esAPI, d time.Duration) {
	rt := reportsRuntime(a)
	rt.mu.Lock()
	rt.offset += d
	rt.mu.Unlock()
}

// reportsManual stops a's background runner from passing (tests).
func reportsManual(a *esAPI) {
	rt := reportsRuntime(a)
	rt.mu.Lock()
	rt.manual = true
	rt.mu.Unlock()
}

// reportsForget drops the runner's memory of its last runs (tests: a
// restarted runner, or another node's).
func reportsForget(a *esAPI) {
	rt := reportsRuntime(a)
	rt.mu.Lock()
	rt.last = map[string]int64{}
	rt.mu.Unlock()
}

// reportsTick runs one runner pass now (tests).
func reportsTick(a *esAPI) error { return a.reportsPass(context.Background()) }

func reportsStartRunner(a *esAPI) {
	interval := reportsJobInterval
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-a.n.done:
				return
			case <-t.C:
			}
			rt := reportsRuntime(a)
			rt.mu.Lock()
			manual := rt.manual
			rt.mu.Unlock()
			if manual || a.n.curView().catalog[reportsDefIndex] == nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			a.reportsPass(ctx)
			cancel()
		}
	}()
}

// reportsLastFire is the latest fire time of s in (after, now], epoch ms.
func reportsLastFire(s *rpSchedule, after, now int64) (int64, bool) {
	var delay int64
	if s.delay != nil {
		delay = *s.delay
	}
	if !s.cron {
		unit, ok := rpUnits[reportsUpper(s.unit)]
		p := s.period * unit.Milliseconds()
		st := s.start + delay
		if !ok || p <= 0 || now < st {
			return 0, false
		}
		f := st + (now-st)/p*p
		return f, f > after
	}
	c, err := ismParseCron(s.expr)
	if err != nil {
		return 0, false
	}
	loc, e := rpZone(s.tz)
	if e != nil {
		return 0, false
	}
	// fire times f with f - delay a cron minute
	t := time.UnixMilli(after - delay).In(loc)
	end := now - delay
	var last int64
	found := false
	for {
		n, ok := c.next(t)
		if !ok || n.UnixMilli() > end {
			break
		}
		last, found = n.UnixMilli(), true
		t = n
	}
	return last + delay, found
}

func reportsUpper(s string) string {
	b := []byte(s)
	for i, c := range b {
		if 'a' <= c && c <= 'z' {
			b[i] = c - 32
		}
	}
	return string(b)
}

// reportsRunID is the id of a job's instance for one fire time.
func reportsRunID(def string, fire int64) string {
	h := sha256.Sum256([]byte(def + "@" + strconv.FormatInt(fire, 10)))
	return base64.RawURLEncoding.EncodeToString(h[:15])
}

// reportsPass runs every job whose fire time has come.
func (a *esAPI) reportsPass(ctx context.Context) error {
	rt := reportsRuntime(a)
	rt.pass.Lock()
	defer rt.pass.Unlock()
	if a.n.curView().catalog[reportsDefIndex] == nil {
		return nil
	}
	var errs []error
	for from := 0; ; from += 1000 {
		_, hits, err := a.reportsSearch(ctx, reportsDefIndex, from, 1000)
		if err != nil {
			return err
		}
		for _, h := range hits {
			if err := a.reportsRunJob(ctx, rt, h); err != nil {
				errs = append(errs, err)
			}
		}
		if len(hits) < 1000 || from+2000 > 10000 {
			break
		}
	}
	return errors.Join(errs...)
}

func (a *esAPI) reportsRunJob(ctx context.Context, rt *reportsRT, h reportsHit) error {
	d, err := reportsDefOf(h.id, h.src)
	if err != nil {
		return nil // not a definition the runner can read; the plugin skips it too
	}
	tr := d.def.trigger
	if !d.def.enabled || !rpScheduleType(tr.typ) || tr.sched == nil {
		return nil
	}
	now := reportsNow(a).UnixMilli()
	rt.mu.Lock()
	after := max(d.updated, rt.last[d.id])
	rt.mu.Unlock()
	fire, ok := reportsLastFire(tr.sched, after, now)
	if !ok {
		return nil
	}
	stamp := reportsStamp(a)
	in := &rpInst{updated: stamp, created: stamp,
		begin: time.UnixMilli(fire).Add(-time.Duration(d.def.format.duration)).UnixMilli(), end: fire,
		tenant: d.tenant, access: d.access, details: d, status: "Success"}
	if _, err := a.reportsStoreInst(ctx, reportsRunID(d.id, fire), in); err != nil {
		var ee *esError
		if !errors.As(err, &ee) || ee.Status != 409 {
			return err
		}
	}
	rt.mu.Lock()
	rt.last[d.id] = fire
	rt.mu.Unlock()
	return nil
}
