package idempotency

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestKeyTime(t *testing.T) {
	before := time.Now().Truncate(time.Millisecond)
	key := NewKey()
	made, ok := KeyTime(key)
	if !ok || made.Before(before) || time.Since(made) > time.Minute || len(key) > MaxKeyLen {
		t.Fatalf("KeyTime(%q) = %v, %v", key, made, ok)
	}
	if NewKey() == key {
		t.Fatal("two keys are the same")
	}
	step := StepKey(key, "refund-1")
	if m, ok := KeyTime(step); !ok || !m.Equal(made) {
		t.Fatalf("KeyTime(%q) = %v, %v, want the run's %v", step, m, ok, made)
	}
	if step != StepKey(key, "refund-1") || step == StepKey(key, "refund-2") || step == StepKey(NewKey(), "refund-1") {
		t.Fatal("step keys are not stable or not distinct")
	}
	for _, k := range []string{"", "k", "mcpk_", StepKey("run", "step"), key[1:], key + "0", strings.Replace(key, "mcpk_0", "mcpk_g", 1), strings.Replace(key, "mcpk_0", "mcpk_-", 1)} {
		if m, ok := KeyTime(k); ok {
			t.Errorf("KeyTime(%q) = %v", k, m)
		}
	}
}

func BenchmarkFingerprint(b *testing.B) {
	for _, n := range []int{0, 1 << 10, 16 << 10} {
		args := json.RawMessage(fmt.Sprintf(`{"order_id":"o1","amount_minor":1250,"note":%q}`, strings.Repeat("x", n)))
		b.Run(fmt.Sprintf("note=%dB", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Fingerprint("charge", args); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
