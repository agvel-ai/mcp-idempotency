// Command mutate breaks the library on purpose, one guarantee at a time, and
// checks that a test notices. Run it from the root of the module:
//
//	go run ./internal/mutate
//
// It changes no files: each broken version is given to the compiler as an
// overlay. Mutants that need PostgreSQL are left out unless
// IDEMPOTENCY_TEST_POSTGRES is set.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"
)

type mutant struct {
	name     string // what no longer holds
	file     string
	old, new string // old must occur exactly once
	pkg, run string // the tests that should fail
}

const sqlite, pg, file = "./sqlitestore", "./postgresstore", "./filestore"

var mutants = []mutant{
	{"a vanished one-shot call is run again", "server.go",
		"	if c.opts.Check == nil {\n		lease.stop()", "	if c.opts.Check == nil {\n		return nil, false, nil\n	}\n	if c.opts.Check == nil {\n		lease.stop()", ".", "EveryInterleaving"},
	{"a handler error frees the key", "server.go", "err != nil && !refused(err):", "false:", ".", "HandlerError|JSONRPCError"},
	{"a stored result is not replayed but run again", "server.go", "if rec.State == Acquired {", "if rec.State == Acquired || rec.State == Done {", ".", "EveryInterleaving|Replay"},
	{"a key can be used with other arguments", "server.go", "if !fingerprintMatches(rec.Fingerprint, c.fp) {", "if false {", ".", "KeyConflict"},
	{"callers share keys", "server.go", `strconv.Itoa(len(scope)) + ":" + scope + "|" + key`, `strconv.Itoa(0) + "|" + key`, ".", "Scope|StatusTool"},
	{"the lease is not renewed", "server.go", "err := c.store.Extend(ctx, c.storeKey, r.token, c.opts.Lease)", "err := ctx.Err()", ".", "LeaseRenewed"},
	{"a handler that lost its key goes on", "server.go", "r.cancel(ErrLeaseLost)", "_ = ErrLeaseLost", ".", "LeaseLoss"},
	{"an unsure check runs the tool", "server.go", "case err == nil && v.Finding == DidNotHappen:", "case v.Finding != Happened:", ".", "EveryInterleaving|TestCheck"},
	{"the tool runs after a check outlasted the lease", "server.go", "			renew = true\n", "", ".", "CheckOutlasts"},
	{"the tool runs though a stall cost the call its key", "server.go", "renew := elapsed(began) > c.opts.Lease/2", "renew := false", ".", "EveryInterleaving|StallBeforeTool"},
	{"a handler goes on when the store cannot renew its lease", "server.go", "(lost || elapsed(r.held) >= c.opts.Lease)", "lost", ".", "StoreOutage"},
	{"a raised TTL makes old keys good again", "server.go", "if o.MaxKeyAge <= 0 || o.MaxKeyAge > o.TTL {", "if true {", ".", "OldKey"},
	{"a second run that did nothing frees the key of the first", "server.go", "case rec.TakenOver && c.effect == Repeatable &&", "case false &&", ".", "PartialFailure|EveryInterleaving"},
	{"a key is kept for a call that never ran", "server.go", "if !rec.TakenOver && c.release(ctx, rec) == nil {", "if false {", ".", "StoreFailsBefore|StallBefore"},
	{"a flow that starts over waits for a vanished round", "server.go", "		c.fp = rec.Fingerprint\n		return nil, false, nil", "		return nil, true, c.inProgress(\"another call\")", ".", "InputFlow"},
	{"a released result is called executed", "server.go", "c.withStatus(ctr, StatusReleased)", "c.withStatus(ctr, StatusExecuted)", ".", "EveryInterleaving"},
	{"a late call settles the outcome of another", "server.go", "return strconv.AppendUint(bytes.Clone(unknownPrefix), fence, 10)", "return strconv.AppendUint(bytes.Clone(unknownPrefix), 0, 10)", ".", "LateFinish"},
	{"a late call does not settle its own outcome", "server.go", "errors.Is(err, ErrNotHolder) && c.runsOnce() && !isUnknown(data)", "false", ".", "LateFinish"},
	{"an expired key is run", "server.go", "case age > c.opts.MaxKeyAge-skew:", "case false:", ".", "OldKey"},
	{"a key is trusted up to the very end of its record", "server.go", "case age > c.opts.MaxKeyAge-skew:", "case age > c.opts.MaxKeyAge:", ".", "OldKey"},
	{"a key from the future is run", "server.go", "case age < -skew && c.opts.RequireTimedKeys:", "case false:", ".", "RequireTimedKeys"},
	{"a failed tool's writes are committed", "tx.go", "err := tx.Undo(sctx)", "err := sctx.Err()", ".", "TransactionalTool"},
	{"an unconfirmed commit is reported as rolled back", "tx.go", "case errors.Is(err, ErrRolledBack):", "case errors.Is(err, err):", ".", "TransactionalTool|EveryInterleaving"},
	{"an unconfirmed commit is reported as done", "tx.go", "	case err == nil:\n		c.event(outcome)", "	case !errors.Is(err, ErrRolledBack):\n		c.event(outcome)", ".", "TransactionalTool"},
	{"a transaction stays open after a panic", "tx.go", "defer tx.Rollback() // also when the handler panics", "", ".", "TransactionalTool"},
	{"a tool that committed by itself and failed did nothing", "tx.go", "case rec.State == Free:", "case rec.State != 0:", ".", "TransactionalTool"},
	{"a success that is not kept is rolled back", "tx.go", "case ctr.IsError && !c.opts.Cache(ctr):", "case !c.opts.Cache(ctr):", ".", "TransactionalTool"},
	{"the status tool shows other callers' calls", "status.go", "rec, err := store.Lookup(ctx, storeKey(s, in.Key))", `rec, err := store.Lookup(ctx, storeKey("alice", in.Key))`, ".", "StatusTool"},
	{"the client retries a server that does not deduplicate", "client.go", "safe := tr.idempotent || dedupes", "safe := true", ".", "NotRetriedWithoutDedupe"},
	{"the client sends a new key with every attempt", "client.go", "		res, err := r.attempt(ctx, next, method, req)", "		if p, ok := req.GetParams().(*mcp.CallToolParams); ok && key != \"\" {\n			p.Meta[MetaKey] = NewKey()\n		}\n		res, err := r.attempt(ctx, next, method, req)", ".", "LostResponse|ExactlyOnce"},
	{"a late error hides an earlier attempt", "client.go", "if !unknown && open && !settles(res, err, dedupes) {", "if false {", ".", "LateError"},
	{"memory: a lapsed key looks new", "store.go", "rec.TakenOver, rec.Vanished = true, r.fence", "_ = r.fence", "./storetest", "."},
	{"memory: a stale holder can finish", "store.go", "if r == nil || r.done || r.token() != token {", "if r == nil || r.done {", "./storetest", "."},
	{"memory: a resolve overwrites whatever is there", "store.go", "!r.done && now.Before(r.until) || !bytes.Equal(r.result, old.Result) {", "false {", "./storetest", "."},

	{"sqlite: the tool's writes outlive a rolled back transaction", "sqlitestore/sqlitestore.go", "return 1 // turns the commit into a rollback", "return 0", sqlite, "InterruptedWrite"},
	{"sqlite: fences start again", "sqlitestore/sqlitestore.go", "INTEGER PRIMARY KEY AUTOINCREMENT", "INTEGER PRIMARY KEY", sqlite, "TestStore"},
	{"sqlite: a stale holder can finish", "sqlitestore/sqlitestore.go", "forget_at = ? WHERE key = ? AND token = ? AND done = 0", "forget_at = ? WHERE key = ? AND ? <> '' AND done = 0", sqlite, "TestStore"},
	{"sqlite: a lookup misses a running transaction", "sqlitestore/sqlitestore.go", "if err == nil && rec.State == idempotency.Free {", "if false {", sqlite, "TestTxStore"},
	{"sqlite: callers are told before the disk has it", "internal/onesync/onesync.go", "err = g.Sync()", "go g.Sync()", sqlite, "PowerCut"},
	{"sqlite: a sync counts for commits made after it began", "internal/onesync/onesync.go", "	g.next = nil // whoever", "	defer func() { g.mu.Lock(); g.next = nil; g.mu.Unlock() }() // whoever", sqlite, "LateCommit"},
	{"sqlite: a tool's writes are not synced", "sqlitestore/sqlitestore.go", "Sync: s.log.Wait,", "", sqlite, "PowerCut"},
	{"sqlite: a result is told before its call has synced it", "sqlitestore/wal.go", "if version != r.synced {", "if false {", sqlite, "DoneIsSynced"},
	{"sqlite: a duplicate of a transaction is told before the sync", "sqlitestore/sqlitestore.go", "err = s.log.Wait() // the call that is done", "_ = s.log.Wait // the call that is done", sqlite, "DuplicateOfTransaction"},
	{"sqlite: one change that fails takes others with it", "sqlitestore/writer.go", "err == nil || len(mine) == 1", "true", sqlite, "FailsAlone"},
	{"sqlite: a transaction begins after a failed sync", "sqlitestore/sqlitestore.go", "	if err := s.log.Failed(); err != nil {\n		return rec, nil, err\n	}\n", "", sqlite, "FailedSync"},
	{"sqlite: a call that got its key is refused as the store closes", "sqlitestore/sqlitestore.go", "s.log.Stop(nil,", "s.log.Stop(errClosed,", sqlite, "CloseDuringCalls"},
	{"sqlite: a failed sync is forgotten", "internal/onesync/onesync.go", "		g.err = err\n", "", sqlite, "FailedSync"},
	{"sqlite: expired rows pile up", "sqlitestore/sqlitestore.go", "s.calls.Add(1)%sweepEvery == 1", "false", sqlite, "Swept"},
	{"sqlite: only the first rows are swept", "sqlitestore/sqlitestore.go", "s.swept.Store(to)", "s.swept.Store(0)", sqlite, "Swept"},
	{"sqlite: the sweep never starts over", "sqlitestore/sqlitestore.go", "	if n < sweepRows {\n		s.swept.Store(0)", "	if n < 0 {\n		s.swept.Store(0)", sqlite, "Swept"},
	{"sql: the end of the request ends the transaction", "internal/sqltx/sqltx.go", "context.WithCancel(context.WithoutCancel(ctx))", "context.WithCancel(ctx)", sqlite, "TestTxStore"},
	{"sql: a rolled back tool is reported as done", "internal/sqltx/sqltx.go", "	case committed:\n		return nil", "	case committed || true:\n		return nil", sqlite, "TestTxStore"},
	{"kill: the claim is committed before the effect", "sqlitestore/sqlitestore.go", "	rec, err = s.claim(ctx, tx, []byte(key), fingerprint, time.Now(), 0, keep)", "	rec, err = s.claim(ctx, tx, []byte(key), fingerprint, time.Now(), 0, keep)\n	tx.Commit()", "./internal/killtest", "KilledAtEachPoint/sqlite/transfer"},

	{"file: callers are told before the disk has it", "filestore/log.go", "	if err := s.syncFile(seg.f); err != nil {\n		return err\n	}\n", "", file, "PowerCut"},
	{"file: a new file is not sure to be found", "filestore/log.go", "errors.Join(s.syncFile(g.f), s.syncDir(s.dir))", "s.syncFile(g.f)", file, "PowerCut"},
	{"file: a duplicate is told before the disk has it", "filestore/filestore.go", "	if err := s.wait(block); err != nil {\n		return idempotency.Record{}, err\n	}\n", "	_ = block\n", file, "WaitsForTheDisk"},
	{"file: a key looks free before the disk has it", "filestore/filestore.go", "idempotency.Free}, s.wait(block)", "idempotency.Free}, nil", file, "LookupWaits"},
	{"file: a call that got its key is refused as the store closes", "filestore/filestore.go", "s.disk.Wait(); s.synced.Load() < block {", "s.disk.Wait(); err != nil {", file, "CloseWhile"},
	{"file: what a killed process wrote is taken for synced", "filestore/log.go", "	return at, s.syncFile(g.f)\n", "	return at, nil\n", file, "PowerCut"},
	{"file: what a failed sync left is taken for written", "filestore/log.go", "g.f.WriteAt(b[start:at], start)", "g.f.WriteAt(nil, start)", file, "WrittenAgain"},
	{"file: a file that a killed process deleted comes back", "filestore/log.go", "if len(paths) > 0 {\n		err = s.syncDir(s.dir)", "if len(paths) > 0 {\n		err = nil", file, "KilledWhile"},
	{"file: a new directory is not sure to last", "filestore/log.go", "err = s.syncDir(filepath.Dir(s.dir));", "err = nil;", file, "NewDirectory"},
	{"file: a stale holder can finish", "filestore/filestore.go", "r == nil || r.done || r.token() != token", "r == nil || r.done", file, "TestStore"},
	{"file: a retry takes a key from a live call", "filestore/filestore.go", "if state != idempotency.Lapsed || ", "if state == idempotency.Done || ", file, "TestStore"},
	{"file: another call takes over a lapsed key", "filestore/filestore.go", " || old.fingerprint != fingerprint {", " {", file, "TestStore"},
	{"file: a takeover is not reported", "filestore/filestore.go", "rec.TakenOver, rec.Vanished = true, old.fence", "", file, "TestStore"},
	{"file: two callers settle the same outcome", "filestore/filestore.go", "r.block != seen {", "r.block != seen && false {", file, "TestStore"},
	{"file: a wrong result is returned", "filestore/filestore.go", "!= sum {", "!= sum && false {", file, "DamagedResult"},
	{"file: a damaged log is used", "filestore/log.go", "s.seq+uint64(len(rest))); ok {", "s.seq+uint64(len(rest))); ok && false {", file, "DamagedLog"},
	{"file: an incomplete write stays in the log", "filestore/log.go", "	if len(rest) > 0 {\n		// Once", "	if false {\n		// Once", file, "CutOff"},
	{"file: a released key comes back", "filestore/log.go", "			delete(s.records, key)\n			continue\n", "			continue\n", file, "LikeMemoryStore"},
	{"file: keys that are needed are deleted", "filestore/log.go", " || now.UnixMicro() < old.forget {", " {", file, "Segments"},
	{"file: the last fence is deleted", "filestore/log.go", "s.segs[1].f == nil || ", "", file, "Fences"},
	{"file: old keys pile up in memory", "filestore/filestore.go", "	s.sweep(now)\n", "", file, "Forgotten"},
	{"file: old files pile up", "filestore/log.go", "	return s.deleteOld(time.Now())\n", "	return nil\n", file, "Forgotten"},
	{"file: two processes share it", "filestore/log.go", "syscall.LOCK_EX|", "syscall.LOCK_SH|", file, "OneProcess"},
	{"postgres: two calls can claim a key at once", "postgresstore/postgresstore.go", "	if !locked {", "	if false {", pg, "TestStore|TestTxStore"},
	{"postgres: a lookup misses a running transaction", "postgresstore/postgresstore.go", "			if !free {", "			if false {", pg, "TestTxStore"},
	{"postgres: another call's commit counts as this one's", "postgresstore/postgresstore.go", "if r.token != rec.Token {", "if false {", pg, "Stalled"},
	{"postgres: a stalled transaction holds its key for good", "postgresstore/postgresstore.go", "min(max(d.Milliseconds(), 1), math.MaxInt32)", "min(0, math.MaxInt32)", pg, "Stalled"},
	{"postgres: a lost answer to a commit is not looked up", "postgresstore/postgresstore.go", "			committed = true\n", "", pg, "TestTxStore|LostAnswer"},
	{"postgres: a lost answer to a claim leaves the key held", "postgresstore/postgresstore.go", "if r.token == was.Token {", "if false {", pg, "LostAnswer"},
	{"postgres: a quick claim ignores a running transaction", "postgresstore/postgresstore.go", "WHERE pg_try_advisory_xact_lock($6)", "WHERE $6::bigint IS NOT NULL", pg, "TestTxStore"},
	{"postgres: a lapsed hold looks live", "postgresstore/postgresstore.go", "AND (done OR until > clock_timestamp())", "AND (done OR true)", pg, "TestStore"},
	{"postgres: a claim that arrives late holds the key", "postgresstore/postgresstore.go", "		if r.State != idempotency.Free {", "		if true {", pg, "LateClaim"},
	{"postgres: a sweep lets a late claim through", "postgresstore/postgresstore.go", "AND forget_at <= clock_timestamp() AND until <= clock_timestamp()", "AND forget_at <= clock_timestamp()", pg, "LateClaim"},
	{"postgres: a bad connection means that nothing was sent", "postgresstore/postgresstore.go", "case err != nil && !refused(err):", "case err != nil && !refused(err) && !errors.Is(err, driver.ErrBadConn):", pg, "BadConnection"},
	{"postgres: a key that another server took after a bad connection is held twice", "postgresstore/postgresstore.go", "			known = err == nil\n", "			known, rec.State = err == nil, idempotency.Acquired\n", pg, "BadConnection"},
	{"postgres: Acquire outlasts its context", "postgresstore/postgresstore.go", "	case <-ctx.Done():\n		return idempotency.Record{}, cause\n", "", pg, "EndsWithContext"},
	{"postgres: a claim that nobody waits for keeps the key", "postgresstore/postgresstore.go", "				s.Release(settle, key, rec.Token)\n", "", pg, "EndsWithContext"},
	{"postgres: a caller that gives up erases a vanished call", "postgresstore/postgresstore.go", "s.Extend(settle, key, rec.Token, 0)", "s.Release(settle, key, rec.Token)", pg, "EndsWithContext"},
	{"postgres: a sweep mixes up partitions", "postgresstore/postgresstore.go", "WHERE key = ANY (ARRAY(\n			SELECT key FROM", "WHERE ctid = ANY (ARRAY(\n			SELECT ctid FROM", pg, "Partitions"},
	{"postgres: a refused claim is looked for", "postgresstore/postgresstore.go", "	return state != \"\"", "	return false", pg, "Refused"},
	{"postgres: a strict default is not noticed", "postgresstore/postgresstore.go", "		s.strict.Store(true)\n", "", pg, "Strict"},
	{"postgres: a resolve overwrites whatever is there", "postgresstore/postgresstore.go", "AND result IS NOT DISTINCT FROM $4", "AND $4::bytea IS NOT DISTINCT FROM $4", pg, "TestStore"},
	{"postgres: expired rows pile up", "postgresstore/postgresstore.go", "	if n%sweepEvery != 1 {", "	if true {", pg, "Swept"},
	{"postgres: only the first pages are swept", "postgresstore/postgresstore.go", "int64(n/sweepEvery), s.table", "0, s.table", pg, "Swept"},
}

func main() {
	dir, err := os.MkdirTemp("", "mutate")
	if err != nil {
		fail(err)
	}
	defer os.RemoveAll(dir)
	havePG := os.Getenv("IDEMPOTENCY_TEST_POSTGRES") != ""

	results := make([]string, len(mutants))
	slots := make(chan struct{}, max(runtime.NumCPU()/3, 1))
	var wg sync.WaitGroup
	for i, m := range mutants {
		if m.pkg == pg && !havePG {
			results[i] = "left out"
			continue
		}
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			results[i] = try(m, filepath.Join(dir, fmt.Sprint(i)))
		})
	}
	wg.Wait()

	missed := 0
	fmt.Println("| broken on purpose | noticed by |\n|---|---|")
	for i, m := range mutants {
		fmt.Printf("| %s | %s |\n", m.name, results[i])
		if strings.HasPrefix(results[i], "NOT") {
			missed++
		}
	}
	if missed > 0 {
		fail(fmt.Errorf("%d mutants went unnoticed", missed))
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "mutate:", err)
	os.Exit(1)
}

var failed = regexp.MustCompile(`(?m)^--- FAIL: (\S+)`)

func try(m mutant, tmp string) string {
	src, err := os.ReadFile(m.file)
	if err != nil {
		return "NOT TRIED: " + err.Error()
	}
	if n := strings.Count(string(src), m.old); n != 1 {
		return fmt.Sprintf("NOT TRIED: the text to change occurs %d times", n)
	}
	abs, err := filepath.Abs(m.file)
	if err != nil {
		return "NOT TRIED: " + err.Error()
	}
	overlay, _ := json.Marshal(map[string]any{"Replace": map[string]string{abs: tmp + ".go"}})
	if err := os.WriteFile(tmp+".go", []byte(strings.Replace(string(src), m.old, m.new, 1)), 0o600); err != nil {
		return "NOT TRIED: " + err.Error()
	}
	if err := os.WriteFile(tmp+".json", overlay, 0o600); err != nil {
		return "NOT TRIED: " + err.Error()
	}
	if out, err := exec.Command("go", "test", "-overlay", tmp+".json", "-run", "^$", m.pkg).CombinedOutput(); err != nil {
		return "NOT TRIED: does not build: " + firstLine(out)
	}
	out, err := exec.Command("go", "test", "-overlay", tmp+".json", "-count=1", "-vet=off",
		"-timeout", (50 * time.Second).String(), "-run", m.run, m.pkg).CombinedOutput()
	switch names := failed.FindAllStringSubmatch(string(out), 3); {
	case err == nil:
		return "NOT NOTICED"
	case len(names) > 0:
		var list []string
		for _, n := range names {
			list = append(list, "`"+n[1]+"`")
		}
		return strings.Join(list, ", ")
	case strings.Contains(string(out), "test timed out"):
		return "`" + m.run + "` (never ends)"
	}
	return "`" + m.run + "` (" + firstLine(out) + ")"
}

func firstLine(out []byte) string {
	for l := range strings.Lines(string(out)) {
		if l = strings.TrimSpace(l); l != "" && !strings.HasPrefix(l, "#") {
			return l
		}
	}
	return "no output"
}
