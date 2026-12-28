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
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "mutate:", err)
		os.Exit(1)
	}
}

func run() error {
	dir, err := os.MkdirTemp("", "mutate")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	havePG := os.Getenv("IDEMPOTENCY_TEST_POSTGRES") != ""

	noticed := make([]string, len(mutants))
	errs := make([]error, len(mutants))
	slots := make(chan struct{}, max(runtime.NumCPU()/3, 1))
	var wg sync.WaitGroup
	for i, m := range mutants {
		if m.pkg == pg && !havePG {
			noticed[i] = "left out"
			continue
		}
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			noticed[i], errs[i] = m.try(filepath.Join(dir, fmt.Sprint(i)))
		})
	}
	wg.Wait()

	missed := 0
	fmt.Println("| broken on purpose | noticed by |\n|---|---|")
	for i, m := range mutants {
		if errs[i] != nil {
			missed++
			noticed[i] = errs[i].Error()
		}
		fmt.Printf("| %s | %s |\n", m.name, noticed[i])
	}
	if missed > 0 {
		return fmt.Errorf("%d mutants went unnoticed", missed)
	}
	return nil
}

var (
	errNotNoticed = errors.New("NOT NOTICED")
	failed        = regexp.MustCompile(`(?m)^--- FAIL: (\S+)`)
)

// try returns the tests that notice m. Its files begin with the path tmp.
func (m mutant) try(tmp string) (noticedBy string, err error) {
	overlay, err := m.write(tmp)
	if err != nil {
		return "", fmt.Errorf("NOT TRIED: %w", err)
	}
	if out, err := goTest(overlay, "-run", "^$", m.pkg); err != nil {
		return "", fmt.Errorf("NOT TRIED: does not build: %s", firstLine(out))
	}
	out, err := goTest(overlay, "-count=1", "-vet=off", "-timeout", "50s", "-run", m.run, m.pkg)
	if err == nil {
		return "", errNotNoticed
	}
	var names []string
	for _, n := range failed.FindAllStringSubmatch(out, 3) {
		names = append(names, "`"+n[1]+"`")
	}
	switch {
	case len(names) > 0:
		return strings.Join(names, ", "), nil
	case strings.Contains(out, "test timed out"):
		return "`" + m.run + "` (never ends)", nil
	}
	return "`" + m.run + "` (" + firstLine(out) + ")", nil
}

// write writes the broken version of the file, and the overlay that puts it in the
// place of the real one.
func (m mutant) write(tmp string) (overlay string, err error) {
	src, err := os.ReadFile(m.file)
	if err != nil {
		return "", err
	}
	if n := strings.Count(string(src), m.old); n != 1 {
		return "", fmt.Errorf("the text to change occurs %d times", n)
	}
	abs, err := filepath.Abs(m.file)
	if err != nil {
		return "", err
	}
	replace, err := json.Marshal(map[string]any{"Replace": map[string]string{abs: tmp + ".go"}})
	if err != nil {
		return "", err
	}
	broken := strings.Replace(string(src), m.old, m.new, 1)
	return tmp + ".json", errors.Join(
		os.WriteFile(tmp+".go", []byte(broken), 0o600),
		os.WriteFile(tmp+".json", replace, 0o600))
}

func goTest(overlay string, args ...string) (out string, err error) {
	b, err := exec.Command("go", append([]string{"test", "-overlay", overlay}, args...)...).CombinedOutput()
	return string(b), err
}

func firstLine(out string) string {
	for l := range strings.Lines(out) {
		if l = strings.TrimSpace(l); l != "" && !strings.HasPrefix(l, "#") {
			return l
		}
	}
	return "no output"
}
