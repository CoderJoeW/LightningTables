package com.coderjoe.lightningtables.core.services

import org.jetbrains.exposed.v1.jdbc.JdbcTransaction
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import java.sql.Connection
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

/**
 * Fills a new lightning table with the rows that already exist, while the base table stays in use.
 *
 * The base table is locked only while the triggers are created. After that, rows are added in chunks
 * of [chunkSize], each in its own short transaction, so the size of the table does not matter: there is
 * no long-running transaction or snapshot. Changes made in the meantime are handled by the
 * [BackfillChangeLog].
 */
class BackfillService(
    private val chunkSize: Int = 5_000,
    private val threadCount: Int = 4,
) {
    /**
     * [onProgress] receives the number of finished chunks and the expected total. The total is an
     * estimate until the last chunk has been handed out, and is always above `completed` before the end.
     */
    fun backfill(
        context: BackfillContext,
        triggerStatements: List<String>,
        onProgress: ((completed: Int, total: Int) -> Unit)? = null,
    ) {
        val primaryKey = PrimaryKey.of(context.baseTableName)
        val changeLog = BackfillChangeLog(context, primaryKey)
        val createdTriggers = mutableListOf<String>()

        BackfillChangeLog.drop(context.lightningTableName)
        try {
            runAll(listOf(changeLog.createTable))
            val lastKey = createTriggers(context, primaryKey, changeLog, triggerStatements, createdTriggers)
            if (lastKey != null) {
                addExistingRows(context, changeLog, ChunkQueue(context.baseTableName, primaryKey, lastKey), onProgress)
                write(changeLog.removeEmptyGroups)
            }
            BackfillChangeLog.drop(context.lightningTableName)
        } catch (e: Throwable) {
            // Without a complete backfill the triggers would maintain wrong totals.
            runCatching {
                runAll(createdTriggers.map { "DROP TRIGGER IF EXISTS $it" })
                BackfillChangeLog.drop(context.lightningTableName)
            }.onFailure(e::addSuppressed)
            throw e
        }
    }

    /** Creates all triggers at one moment in time. Returns the highest primary key at that moment, if there are rows. */
    private fun createTriggers(
        context: BackfillContext,
        primaryKey: PrimaryKey,
        changeLog: BackfillChangeLog,
        triggerStatements: List<String>,
        createdTriggers: MutableList<String>,
    ): String? =
        transaction {
            maxAttempts = 1
            execute("LOCK TABLES `${context.baseTableName}` WRITE, `${context.lightningTableName}` WRITE")
            try {
                triggerStatements.forEach { statement ->
                    execute(statement)
                    TRIGGER_NAME.find(statement)?.let { createdTriggers += it.groupValues[1] }
                }
                val lastKey =
                    queryString(
                        "SELECT ${primaryKey.asLiteral} FROM `${context.baseTableName}` ORDER BY ${primaryKey.column} DESC LIMIT 1",
                    )
                lastKey?.let { changeLog.createTriggers(it) }?.forEach { execute(it) }
                execute("TRUNCATE TABLE `${context.lightningTableName}`")
                lastKey
            } finally {
                execute("UNLOCK TABLES")
            }
        }

    private fun addExistingRows(
        context: BackfillContext,
        changeLog: BackfillChangeLog,
        chunks: ChunkQueue,
        onProgress: ((completed: Int, total: Int) -> Unit)?,
    ) {
        val completed = AtomicInteger()
        val executor = Executors.newFixedThreadPool(threadCount)
        try {
            val workers =
                List(threadCount) {
                    executor.submit {
                        try {
                            while (true) {
                                val keyRange = chunks.next() ?: break
                                write(addChunkSql(context, changeLog, keyRange))
                                onProgress?.invoke(completed.incrementAndGet(), chunks.expectedTotal())
                            }
                        } catch (e: Throwable) {
                            chunks.stop()
                            throw e
                        }
                    }
                }
            // Wait for every worker, also when one has failed.
            val failures = workers.mapNotNull { worker -> runCatching { worker.get() }.exceptionOrNull() }
            failures.firstOrNull()?.let { throw it.cause ?: it }
        } finally {
            executor.shutdown()
        }
    }

    private fun addChunkSql(
        context: BackfillContext,
        changeLog: BackfillChangeLog,
        keyRange: String,
    ): String {
        val groups = context.groupByColumns.map { "`$it`" }
        val totals = context.aggregates.map { "`${it.alias}`" }
        val sums = context.aggregates.map { if (it.func == "COUNT") "COUNT(*)" else "${it.func}(`${it.col}`)" }
        val groupList = groups.joinToString(", ")

        return """
            INSERT INTO `${context.lightningTableName}` (${(groups + totals).joinToString(", ")})
            SELECT ${(groups + sums).joinToString(", ")}
            FROM (${changeLog.originalRows(keyRange)}) AS original_rows
            ${if (groups.isEmpty()) "" else "GROUP BY $groupList"}
            HAVING COUNT(*) > 0
            ${if (groups.isEmpty()) "" else "ORDER BY $groupList"}
            ON DUPLICATE KEY UPDATE ${totals.joinToString(", ") { "$it = $it + VALUES($it)" }}
            """.trimIndent()
    }

    /**
     * Hands out the base table in primary key order, as SQL conditions of [chunkSize] rows each.
     * Edges are looked up one at a time, so there is no scan up front and gaps between keys do not matter.
     */
    private inner class ChunkQueue(
        private val baseTableName: String,
        private val primaryKey: PrimaryKey,
        private val lastKey: String,
    ) {
        private val estimatedTotal =
            transaction {
                val rows =
                    queryString(
                        "SELECT TABLE_ROWS FROM INFORMATION_SCHEMA.TABLES " +
                            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${baseTableName.replace("'", "''")}'",
                    )
                ((rows?.toLong() ?: 0L) / chunkSize).coerceAtMost(Int.MAX_VALUE - 1L).toInt()
            }
        private var previousEdge: String? = null
        private var handedOut = 0
        private var isFinished = false

        @Synchronized
        fun next(): String? {
            if (isFinished) return null
            val key = primaryKey.column
            val afterPrevious = previousEdge?.let { "$key > $it AND " }.orEmpty()
            val edge =
                transaction {
                    queryString(
                        "SELECT ${primaryKey.asLiteral} FROM `$baseTableName` WHERE $afterPrevious$key <= $lastKey " +
                            "ORDER BY $key LIMIT 1 OFFSET ${chunkSize - 1}",
                    )
                } ?: lastKey
            previousEdge = edge
            handedOut++
            isFinished = edge == lastKey
            return "$afterPrevious$key <= $edge"
        }

        @Synchronized
        fun expectedTotal(): Int = if (isFinished) handedOut else maxOf(estimatedTotal, handedOut + 1)

        @Synchronized
        fun stop() {
            isFinished = true
        }
    }

    /**
     * Runs one statement that updates the lightning table.
     *
     * READ COMMITTED makes INSERT ... SELECT read the base table without locking it. The statement
     * then sees one consistent state of all its tables, which is what the change log relies on.
     */
    private fun write(sql: String) {
        transaction(transactionIsolation = Connection.TRANSACTION_READ_COMMITTED) {
            // Application writes to the same groups can cause a deadlock, which is safe to retry.
            maxAttempts = 10
            minRetryDelay = 10
            maxRetryDelay = 200
            execute(withoutSnapshotIsolation + sql)
        }
    }

    /**
     * With innodb_snapshot_isolation, the default since MariaDB 11.6, a statement fails when a group it
     * updates has changed since the statement started. Chunks share groups, so that happens all the time.
     * It is also harmless, because totals are added to the current value. Older versions lack the variable.
     */
    private val withoutSnapshotIsolation: String by lazy {
        val isAvailable = transaction { queryString("SHOW VARIABLES LIKE 'innodb_snapshot_isolation'") } != null
        if (isAvailable) "SET STATEMENT innodb_snapshot_isolation = OFF FOR " else ""
    }

    private fun runAll(statements: List<String>) {
        transaction { statements.forEach { execute(it) } }
    }

    private fun JdbcTransaction.execute(sql: String) {
        (connection.connection as Connection).createStatement().use { it.execute(sql) }
    }

    private fun JdbcTransaction.queryString(sql: String): String? =
        (connection.connection as Connection).createStatement().use { statement ->
            val rs = statement.executeQuery(sql)
            if (rs.next()) rs.getString(1) else null
        }

    private companion object {
        val TRIGGER_NAME = Regex("CREATE TRIGGER (`[^`]+`)")
    }
}
