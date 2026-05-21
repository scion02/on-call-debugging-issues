package ledger

import java.math.BigDecimal
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentSkipListMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

enum class TransactionType { DEPOSIT, WITHDRAW, TRANSFER_OUT, TRANSFER_IN }
enum class TransactionStatus { SUCCESS, FAILED }

data class Transaction(
    val id: String,
    val type: TransactionType,
    val accountId: String,
    val counterAccountId: String? = null,
    val amount: BigDecimal,
    val balanceAfter: BigDecimal,
    val timestamp: Long,
    val seq: Long,
    val status: TransactionStatus = TransactionStatus.SUCCESS,
    val groupId: String? = null,
)

class AccountNotFoundException(id: String) : RuntimeException("Account not found: $id")
class InsufficientFundsException(id: String) : RuntimeException("Insufficient funds in: $id")

/**
 * Per-account state. The `lock` guards `balance` and `transactions` to ensure
 * balance updates and the matching ledger entry are appended atomically.
 */
internal class Account(val id: String) {
    val lock = ReentrantLock()
    var balance: BigDecimal = BigDecimal.ZERO
        private set
    val transactions: MutableList<Transaction> = CopyOnWriteArrayList()

    fun applyDelta(delta: BigDecimal) {
        balance = balance.add(delta)
    }
}

/**
 * Thread-safe in-memory transaction ledger.
 *
 * Concurrency model:
 *  - Each account has its own ReentrantLock (fine-grained, no global lock).
 *  - Transfers acquire locks in a deterministic order (by accountId) to avoid deadlocks.
 *  - A monotonic `seq` decouples ordering from wall-clock time (handles clock skew / ties).
 *
 * Query optimisations:
 *  - getTransactions(accountId): O(k). Each account keeps its own append-only list.
 *  - getTransactionsByTimestampRange: O(log N + k). A ConcurrentSkipListMap indexes
 *    timestamp -> entries, so range scans use subMap (no full table scan).
 */
class TransactionLedger(private val clock: () -> Long = System::currentTimeMillis) {

    private val accounts = ConcurrentHashMap<String, Account>()
    private val timestampIndex = ConcurrentSkipListMap<Long, MutableList<Transaction>>()
    private val seqGen = AtomicLong(0)

    fun createAccount(accountId: String) {
        accounts.computeIfAbsent(accountId) { Account(it) }
    }

    fun getBalance(accountId: String): BigDecimal {
        val acc = account(accountId)
        return acc.lock.withLock { acc.balance }
    }

    fun deposit(accountId: String, amount: BigDecimal): Transaction {
        validateAmount(amount)
        val acc = account(accountId)
        return acc.lock.withLock {
            acc.applyDelta(amount)
            record(acc, TransactionType.DEPOSIT, amount, counter = null, groupId = null)
        }
    }

    fun withdraw(accountId: String, amount: BigDecimal): Transaction {
        validateAmount(amount)
        val acc = account(accountId)
        return acc.lock.withLock {
            if (acc.balance < amount) throw InsufficientFundsException(accountId)
            acc.applyDelta(amount.negate())
            record(acc, TransactionType.WITHDRAW, amount, counter = null, groupId = null)
        }
    }

    fun transfer(fromId: String, toId: String, amount: BigDecimal): Pair<Transaction, Transaction> {
        require(fromId != toId) { "Cannot transfer to the same account" }
        validateAmount(amount)
        val from = account(fromId)
        val to = account(toId)

        // Deterministic lock ordering prevents A->B vs B->A deadlocks.
        val (first, second) = if (fromId < toId) from to to else to to from
        return first.lock.withLock {
            second.lock.withLock {
                if (from.balance < amount) throw InsufficientFundsException(fromId)
                val groupId = UUID.randomUUID().toString()
                from.applyDelta(amount.negate())
                to.applyDelta(amount)
                val out = record(from, TransactionType.TRANSFER_OUT, amount, counter = toId, groupId = groupId)
                val into = record(to, TransactionType.TRANSFER_IN, amount, counter = fromId, groupId = groupId)
                out to into
            }
        }
    }

    /** O(k) — direct read from the per-account append-only log. */
    fun getTransactions(accountId: String): List<Transaction> =
        account(accountId).transactions.toList()

    /** O(log N + k) — range scan over the timestamp skip-list index. */
    fun getTransactionsByTimestampRange(startInclusive: Long, endInclusive: Long): List<Transaction> {
        require(startInclusive <= endInclusive) { "start must be <= end" }
        val out = ArrayList<Transaction>()
        for (bucket in timestampIndex.subMap(startInclusive, true, endInclusive, true).values) {
            out.addAll(bucket)
        }
        // Stable order: timestamp asc, then seq asc.
        out.sortWith(compareBy({ it.timestamp }, { it.seq }))
        return out
    }

    private fun record(
        acc: Account,
        type: TransactionType,
        amount: BigDecimal,
        counter: String?,
        groupId: String?,
    ): Transaction {
        val txn = Transaction(
            id = UUID.randomUUID().toString(),
            type = type,
            accountId = acc.id,
            counterAccountId = counter,
            amount = amount,
            balanceAfter = acc.balance,
            timestamp = clock(),
            seq = seqGen.incrementAndGet(),
            groupId = groupId,
        )
        acc.transactions.add(txn)
        timestampIndex
            .computeIfAbsent(txn.timestamp) { CopyOnWriteArrayList() }
            .add(txn)
        return txn
    }

    private fun account(id: String): Account =
        accounts[id] ?: throw AccountNotFoundException(id)

    private fun validateAmount(amount: BigDecimal) {
        require(amount.signum() > 0) { "Amount must be positive" }
    }
}
