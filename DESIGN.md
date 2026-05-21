# Thread-Safe Transaction Ledger — LLD

## Requirements recap
- Mutations: `deposit`, `withdraw`, `transfer` — must be thread-safe and atomic.
- Queries (optimised):
  - `getTransactions(accountId)`
  - `getTransactionsByTimestampRange(start, end)` — across all accounts.

## Data model

```
Transaction {
  id              : UUID         // unique txn id
  type            : DEPOSIT | WITHDRAW | TRANSFER_OUT | TRANSFER_IN
  accountId       : String       // owner of this leg
  counterAccountId: String?      // set for transfer legs
  amount          : BigDecimal   // always positive; sign comes from type
  balanceAfter    : BigDecimal   // snapshot for auditing
  timestamp       : Long         // wall-clock millis
  seq             : Long         // monotonic, used as a tiebreaker / total order
  status          : SUCCESS | FAILED
  groupId         : String?      // links the two legs of a transfer
}

Account {
  id         : String
  balance    : BigDecimal     // guarded by `lock`
  lock       : ReentrantLock  // per-account
  transactions: CopyOnWriteArrayList<Transaction>  // append-only log per account
}
```

Why two legs for transfer? Each account sees its own line item in its own
ledger — simpler to render statements and to index. `groupId` lets you
reconstruct the transfer atomically.

Why `BigDecimal`? Money is never a `Double`.

## Concurrency

**Fine-grained per-account locks.** A single global lock would serialise all
traffic; per-account locks let unrelated accounts move in parallel.

**Transfer = two locks, ordered.** Lock acquisition is sorted by `accountId`,
so `A→B` and `B→A` can never deadlock.

**Append + balance update is inside the lock.** Guarantees that the ledger
entry and the balance it records always agree.

**Monotonic `seq` from `AtomicLong`.** Wall-clock timestamps can tie or
skew; `seq` gives an unambiguous total order for sorting/paging.

**Account map = `ConcurrentHashMap`.** Lock-free reads, atomic
`computeIfAbsent` for account creation.

**Timestamp index = `ConcurrentSkipListMap<Long, List<Transaction>>`.**
- Inserts are O(log N) and thread-safe.
- Range queries use `subMap(start, true, end, true)` → no full scan.
- The bucket list is `CopyOnWriteArrayList` so the reader's iteration is safe
  even if a writer appends during the scan.

## Complexity

| Operation                          | Time              | Notes                              |
|------------------------------------|-------------------|------------------------------------|
| deposit / withdraw                 | O(1) amortised    | 1 lock, 1 append, 1 index insert   |
| transfer                           | O(1) amortised    | 2 locks (ordered), 2 records       |
| getTransactions(accountId)         | O(k)              | k = txns for the account           |
| getTransactionsByTimestampRange    | O(log N + k)      | k = txns in the range              |
| getBalance                         | O(1)              | under per-account lock             |

## Edge cases handled
- Negative / zero amount → `IllegalArgumentException`.
- Self-transfer → rejected.
- Insufficient funds → `InsufficientFundsException`, balance untouched.
- Unknown account → `AccountNotFoundException`.
- Concurrent transfer in opposite directions → deadlock-free via ordering.
- Same-millisecond txns → distinguished by `seq`.

---

## Likely follow-ups

1. **Durability / persistence.** Move from in-memory to a write-ahead log +
   periodic snapshot, or back the ledger with an append-only table (Postgres /
   Kafka). How do you ensure exactly-once write of (balance update + ledger
   row)? — single DB txn, or outbox pattern.

2. **Idempotency.** Same `deposit` retried after a network blip shouldn't
   double-credit. Accept a client-supplied `requestId` and dedupe on it
   (bounded cache + DB unique index).

3. **Distributed ledger.** Multi-node: each account sharded to an owner
   (consistent hashing). Transfers across shards → 2PC, saga, or
   reservation-then-commit. Discuss Raft for replicating an account's log.

4. **Hot account contention.** A single very-active account becomes a
   bottleneck on its lock. Mitigations: striped sub-balances ("bucket"
   accounts) that reconcile asynchronously, or batched application of
   deltas.

5. **Query scaling.**
   - Pagination on `getTransactions` (cursor on `seq`, not offset).
   - Range query that filters by `accountId AND timestamp` — add a
     secondary `(accountId, timestamp)` index instead of post-filtering.
   - Move historical data to a cold store; keep last 90 days hot.

6. **Time correctness.** Wall-clock is unreliable across nodes — use
   Hybrid Logical Clocks, or treat `seq` from a central sequencer as the
   source of truth and keep `timestamp` as advisory.

7. **Reversals / corrections.** Never mutate or delete a posted entry —
   post a compensating entry referencing the original (`reversalOf`). Keeps
   the ledger immutable and auditable.

8. **Money types.** Multi-currency: `Money(amount, currency)`. Transfers
   across currencies need an FX leg. No implicit conversions.

9. **Overdraft / limits.** Plug in a `BalancePolicy` (strict, overdraft up
   to N, credit line). Keep policy out of the ledger core.

10. **Observability.** Per-txn-type latency, lock-wait histograms, per-
    account contention metrics. Anomaly detection on balance drift.

11. **Crash recovery.** On restart, replay the persisted log to rebuild
    balances; verify with a Merkle root or running checksum per account.

12. **Snapshot consistency for reports.** A range query during heavy
    writes may interleave. If callers need a point-in-time view, snapshot
    `seq <= S` instead of `timestamp <= T`.

13. **API surface.** Should `transfer` be one call or two (reserve + commit)?
    Reserve+commit gives you authorization-style flows (e.g., card holds).

14. **Security.** Authentication, per-account authorization, rate limiting,
    audit log of *who* initiated each txn (not just what happened).

15. **Testing.** Property-based tests (sum of all deltas == sum of
    balances), concurrent stress tests with `jcstress` or a randomized
    scheduler.
