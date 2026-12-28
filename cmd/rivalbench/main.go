// Command rivalbench runs mcp-idempotency and behavioural models of the other MCP
// idempotency and retry tools through the same seeded faults, and counts
// what each does to the ledger and to the caller.
//
//	go run ./cmd/rivalbench -seeds 5 -n 200
//
// The rivals are not run: each is a small Go model of the policy read from
// its source at a pinned commit (see the file named after each rival, and
// clients.go). Times are scaled 1:100.
package main

import (
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type strategy struct {
	name       string
	client     func(scenario, uint64) mcp.Middleware
	server     serverFactory
	ownTimeout bool // the client applies the per-attempt timeout itself
}

const attempts = 8

func strategies() []strategy {
	return []strategy{
		{name: "no retry"},
		{name: "blind retry", client: blindClient(attempts, time.Millisecond, 5*time.Millisecond), ownTimeout: true},
		// cinar/mcp-resile with a retry policy on the write tool (its README's
		// db_write_* example): 3 attempts, full jitter 150ms..2s, no key. With
		// no policy on the tool it is the "no retry" row.
		{name: "mcp-resile (retry policy on writes)", client: blindClient(3, scaled(150*time.Millisecond), scaled(2*time.Second)), ownTimeout: true},
		{name: "mcp-idempotency (Scope=tenant)", client: mcpretryClient(attempts), server: mcpretryServer(true, idempotency.OneShot), ownTimeout: true},
		{name: "mcp-idempotency (Scope=tenant, Repeatable)", client: mcpretryClient(attempts), server: mcpretryServer(true, idempotency.Repeatable), ownTimeout: true},
		{name: "mcp-idempotency (SingleTenant on a shared server)", client: mcpretryClient(attempts), server: mcpretryServer(false, idempotency.OneShot), ownTimeout: true},
		{name: "mcp-idempotency (Scope=tenant, SQLite file)", client: mcpretryClient(attempts), server: sqliteServer, ownTimeout: true},
		{name: "ogdevhq/mcp-retry-safe", client: ogdevClient(attempts), server: ogdevServer, ownTimeout: true},
		{name: "tripl3tr3s/mcp-tool-idempotency + keyed resend", client: keyedClient(attempts), server: t3Server(true), ownTimeout: true},
		{name: "tripl3tr3s defaults + keyed resend", client: keyedClient(attempts), server: t3Server(false), ownTimeout: true},
		{name: "krish-shahh/mcp-idempotent + blind client", client: blindClient(attempts, time.Millisecond, 5*time.Millisecond), server: krishServer, ownTimeout: true},
		{name: "oscarbol09/mcp-redoubt (replay) + blind client", client: blindClient(attempts, time.Millisecond, 5*time.Millisecond), server: redoubtServer, ownTimeout: true},
		{name: "finemcp cache + blind client", client: blindClient(attempts, time.Millisecond, 5*time.Millisecond), server: finemcpServer, ownTimeout: true},
	}
}

func scenarios() []scenario {
	return []scenario{
		{name: "a: drop 10% + lose 20%", drop: 0.1, lose: 0.2, shape: "single"},
		{name: "b: concurrent duplicate, same key", shape: "dupconc", fast: scaled(3 * time.Second)},
		{name: "c: attempt timeout < handler", shape: "single", slowP: 0.3, slow: scaled(10 * time.Second),
			fast: scaled(100 * time.Millisecond), attemptTO: scaled(5 * time.Second)},
		{name: "d1: crash after effect, default store", shape: "single", crash: 0.1},
		{name: "d2: crash after effect, durable store", shape: "single", crash: 0.1, durable: true},
		{name: "e: key reused, other args", shape: "keyreuse"},
		{name: "f: two tenants, same key", shape: "tenants"},
		{name: "g: two intended identical calls", shape: "twin"},
	}
}

func main() {
	n := flag.Int("n", 200, "jobs per run")
	seeds := flag.Int("seeds", 5, "seeds 1..n")
	workers := flag.Int("workers", 8, "concurrent callers")
	only := flag.String("only", "", "run scenarios whose name starts with this")
	flag.Parse()

	fmt.Printf("%d jobs x seeds 1..%d, %d callers (1 in d1/d2), up to %d attempts, times scaled 1:100\n\n", *n, *seeds, *workers, attempts)
	fmt.Println("| scenario | strategy | calls | succeeded | wrong result | duplicate effects | silent false failure | outcome unknown | other failed | ok but no effect | sends/call |")
	fmt.Println("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, sc := range scenarios() {
		if *only != "" && !strings.HasPrefix(sc.name, *only) {
			continue
		}
		w := *workers
		if sc.crash > 0 {
			w = 1 // a restart must not wipe other callers' in-flight calls
		}
		for _, st := range strategies() {
			var sum metrics
			for seed := 1; seed <= *seeds; seed++ {
				m, err := run(st, sc, *n, w, uint64(seed))
				if err != nil {
					log.Fatal(err)
				}
				sum.add(m)
			}
			fmt.Printf("| %s | %s | %d | %d | %d | %d | %d | %d | %d | %d | %.2f |\n", sc.name, st.name, sum.calls,
				sum.ok, sum.wrong, sum.dup, sum.falseFail, sum.unknown, sum.failed-sum.falseFail, sum.missing,
				float64(sum.sends)/float64(sum.calls))
		}
	}
}
