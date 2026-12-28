# Guarantees broken on purpose

`go run ./internal/mutate` on Go 1.27 and PostgreSQL 18. Each row is one change to the
library, and the tests that failed because of it.

| broken on purpose | noticed by |
|---|---|
| a vanished one-shot call is run again | `TestEveryInterleaving` |
| a handler error frees the key | `TestHandlerErrorMarksOutcomeUnknown`, `TestJSONRPCErrorFromHandler` |
| a stored result is not replayed but run again | `TestLostResponseReplayedWhenServerDedupes`, `TestEveryInterleaving`, `TestRT_ReplayFidelity` |
| a key can be used with other arguments | `TestKeyConflict` |
| callers share keys | `TestStatusTool`, `TestScopeSeparatesTenants` |
| the lease is not renewed | `TestLeaseRenewedWhileHandlerRuns` |
| a handler that lost its key goes on | `TestLeaseLossCancelsHandler` |
| an unsure check runs the tool | `TestCheck`, `TestEveryInterleaving` |
| the tool runs after a check outlasted the lease | `TestCheckOutlastsLease` |
| the tool runs though a stall cost the call its key | `TestStallBeforeTool`, `TestEveryInterleaving` |
| a handler goes on when the store cannot renew its lease | `StoreOutage` (never ends) |
| a raised TTL makes old keys good again | `TestOldKeyIsNotRunAgain` |
| a second run that did nothing frees the key of the first | `TestPartialFailure`, `TestEveryInterleaving` |
| a key is kept for a call that never ran | `TestStallBeforeTool`, `TestStoreFailsBeforeTool` |
| a flow that starts over waits for a vanished round | `TestInputFlowStartedOver` |
| a released result is called executed | `TestEveryInterleaving` |
| a late call settles the outcome of another | `TestLateFinish` |
| a late call does not settle its own outcome | `TestLateFinish` |
| an expired key is run | `TestOldKeyIsNotRunAgain` |
| a key is trusted up to the very end of its record | `TestOldKeyIsNotRunAgain` |
| a key from the future is run | `TestRequireTimedKeys` |
| a failed tool's writes are committed | `TestTransactionalTool` |
| an unconfirmed commit is reported as rolled back | `TestTransactionalTool`, `TestEveryInterleaving` |
| an unconfirmed commit is reported as done | `TestTransactionalTool` |
| a transaction stays open after a panic | `TestTransactionalTool` |
| a tool that committed by itself and failed did nothing | `TestTransactionalTool` |
| a success that is not kept is rolled back | `TestTransactionalTool` |
| the status tool shows other callers' calls | `TestStatusTool` |
| the client retries a server that does not deduplicate | `TestLostResponseNotRetriedWithoutDedupe` |
| the client sends a new key with every attempt | `TestLostResponseReplayedWhenServerDedupes`, `TestExactlyOnceUnderFaults` |
| a late error hides an earlier attempt | `TestLateErrorDoesNotSettleEarlierAttempt` |
| memory: a lapsed key looks new | `TestMemoryStore` |
| memory: a stale holder can finish | `TestMemoryStore` |
| memory: a resolve overwrites whatever is there | `TestMemoryStore` |
| sqlite: the tool's writes outlive a rolled back transaction | `TestInterruptedWriteCannotEscapeTransaction` |
| sqlite: fences start again | `TestStore` |
| sqlite: a stale holder can finish | `TestStore` |
| sqlite: a lookup misses a running transaction | `TestTxStore` |
| sqlite: callers are told before the disk has it | `TestPowerCut` |
| sqlite: a sync counts for commits made after it began | `TestLateCommitWaitsForItsOwnSync` |
| sqlite: a tool's writes are not synced | `TestPowerCut` |
| sqlite: a result is told before its call has synced it | `TestDoneIsSyncedBeforeAnyoneIsTold` |
| sqlite: a duplicate of a transaction is told before the sync | `DuplicateOfTransaction` (never ends) |
| sqlite: one change that fails takes others with it | `TestOneChangeFailsAlone` |
| sqlite: a transaction begins after a failed sync | `TestFailedSyncIsFinal` |
| sqlite: a failed sync is forgotten | `TestFailedSyncIsFinal` |
| sqlite: expired rows pile up | `TestExpiredRowsAreSwept` |
| sql: the end of the request ends the transaction | `TestTxStore` |
| sql: a rolled back tool is reported as done | `TestTxStore` |
| kill: the claim is committed before the effect | `TestKilledAtEachPoint` |
| postgres: two calls can claim a key at once | `TestTxStore` |
| postgres: a lookup misses a running transaction | `TestTxStore` (never ends) |
| postgres: another call's commit counts as this one's | `TestStalledTransactionIsEnded` |
| postgres: a stalled transaction holds its key for good | `Stalled` (never ends) |
| postgres: a lost answer to a commit is not looked up | `TestTxStore`, `TestLostAnswerToCommit` |
| postgres: a lost answer to a claim leaves the key held | `TestLostAnswerToCommit` |
| postgres: a quick claim ignores a running transaction | `TestTxStore` (never ends) |
| postgres: a lapsed hold looks live | `TestStore` |
| postgres: a claim that arrives late holds the key | `TestLateClaimTakesNothing` |
| postgres: a sweep lets a late claim through | `TestLateClaimTakesNothing` |
| postgres: a bad connection means that nothing was sent | `TestBadConnection` |
| postgres: a key that another server took after a bad connection is held twice | `TestBadConnection`, `TestKeyTakenAfterBadConnection` |
| postgres: Acquire outlasts its context | `EndsWithContext` (never ends) |
| postgres: a claim that nobody waits for keeps the key | `TestAcquireEndsWithContext` |
| postgres: a caller that gives up erases a vanished call | `TestAcquireEndsWithContext` |
| postgres: a sweep mixes up partitions | `TestSweepOfPartitions` |
| postgres: a refused claim is looked for | `TestRefusedClaimFailsAtOnce` |
| postgres: a strict default is not noticed | `TestStrictDefaultIsolation` |
| postgres: a resolve overwrites whatever is there | `TestStore` |
| postgres: expired rows pile up | `TestExpiredRowsAreSwept` |
| postgres: only the first pages are swept | `TestExpiredRowsAreSwept` |
