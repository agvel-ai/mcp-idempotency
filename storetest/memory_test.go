package storetest_test

import (
	"testing"

	"github.com/agvel-ai/mcp-idempotency"
	"github.com/agvel-ai/mcp-idempotency/storetest"
)

func TestMemoryStore(t *testing.T) {
	storetest.Run(t, func(*testing.T) idempotency.Store { return idempotency.NewMemoryStore() })
}
