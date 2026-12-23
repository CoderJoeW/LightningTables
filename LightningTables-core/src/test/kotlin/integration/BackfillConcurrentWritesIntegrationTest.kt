package com.coderjoe.lightningtables.core.integration

import com.coderjoe.lightningtables.core.services.BackfillService
import com.coderjoe.lightningtables.core.services.LightningTableTriggerGeneratorSqlParser
import com.coderjoe.lightningtables.core.services.LightningTablesService
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DynamicTest
import org.junit.jupiter.api.DynamicTest.dynamicTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestFactory
import java.sql.SQLException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.random.Random

/**
 * Rows may be inserted, updated and deleted while the backfill runs. Triggers record those changes,
 * so the backfill must add exactly the rows that existed when the triggers were created.
 */
class BackfillConcurrentWritesIntegrationTest : DockerComposeTestBase() {
    private val parser = LightningTableTriggerGeneratorSqlParser()

    @AfterEach
    fun dropTables() {
        executeSQL("DROP TABLE IF EXISTS busy, busy_lightning")
    }

    /** The seed has ten rows: ids 1-5 belong to user 1, ids 6-8 to user 2 and ids 9-10 to user 3. */
    private fun assertCorrectWhenWritingDuringBackfill(
        query: String,
        lightningQuery: String,
        writes: List<String>,
    ) {
        val result = parser.generate(query)
        executeSQL(result.lightningTable)

        BackfillService(chunkSize = 1, threadCount = 1)
            .backfill(result.backfillContext, result.triggers.values.toList()) { completed, _ ->
                if (completed == 1) writes.forEach { executeSQL(it) }
            }

        assertEquals(rows(query), rows(lightningQuery))
    }

    private fun duringBackfill(vararg cases: Pair<String, List<String>>): List<DynamicTest> {
        val lightningTable = "transactions_user_id_lightning"
        val queries =
            listOf(
                "SELECT user_id, SUM(cost) AS total FROM transactions GROUP BY user_id" to
                    "SELECT user_id, total FROM $lightningTable",
                "SELECT user_id, SUM(cost) AS total, COUNT(*) AS n FROM transactions GROUP BY user_id" to
                    "SELECT user_id, total, n FROM $lightningTable",
                "SELECT user_id, COUNT(*) AS n FROM transactions WHERE type = 'DEBIT' OR service = 'SMS' GROUP BY user_id" to
                    "SELECT user_id, n FROM $lightningTable",
                "SELECT SUM(cost) AS total FROM transactions" to
                    "SELECT total FROM transactions_lightning",
            )
        return cases.flatMap { (name, writes) ->
            queries.map { (query, lightningQuery) ->
                dynamicTest("$name: $query") {
                    cleanupBeforeTest()
                    assertCorrectWhenWritingDuringBackfill(query, lightningQuery, writes)
                }
            }
        }
    }

    @TestFactory
    fun `writes during the backfill are counted once`() =
        duringBackfill(
            "update a row that is not copied yet" to listOf("UPDATE transactions SET cost = cost + 5 WHERE id = 8"),
            "update a row that is already copied" to listOf("UPDATE transactions SET cost = cost + 5 WHERE id = 1"),
            "delete a row that is not copied yet" to listOf("DELETE FROM transactions WHERE id = 8"),
            "delete a whole group" to listOf("DELETE FROM transactions WHERE user_id = 3"),
            "move a whole group" to listOf("UPDATE transactions SET user_id = 1 WHERE user_id = 3"),
            "replace a whole group" to
                listOf(
                    "DELETE FROM transactions WHERE user_id = 3",
                    "INSERT INTO transactions (user_id, type, service, cost) VALUES (3, 'DEBIT', 'CALL', 2.50)",
                ),
            "reuse a deleted key" to
                listOf(
                    "DELETE FROM transactions WHERE id = 8",
                    "INSERT INTO transactions (id, user_id, type, service, cost) VALUES (8, 1, 'DEBIT', 'CALL', 2.50)",
                ),
            "change primary keys" to
                listOf(
                    "DELETE FROM transactions WHERE id = 7",
                    "UPDATE transactions SET id = 7, cost = 3.33 WHERE id = 10",
                    "UPDATE transactions SET id = 500 WHERE id = 9",
                ),
            "write the same row twice" to
                listOf(
                    "UPDATE transactions SET cost = 1.11 WHERE id = 8",
                    "UPDATE transactions SET cost = 2.22, user_id = 3 WHERE id = 8",
                ),
            "keep the number of rows but change the total" to
                listOf(
                    "INSERT INTO transactions (user_id, type, service, cost) VALUES (3, 'DEBIT', 'CALL', 5.00)",
                    "DELETE FROM transactions WHERE id = 9",
                ),
        )

    @Test
    fun `emptied groups are removed when the total is a DOUBLE`() {
        executeSQL("CREATE TABLE busy (id INT AUTO_INCREMENT PRIMARY KEY, grp INT NOT NULL, kind INT NOT NULL, val DOUBLE NOT NULL)")
        executeSQL("INSERT INTO busy (grp, kind, val) VALUES (1, 1, 0.1), (1, 2, 0.2), (1, 1, 0.3), (2, 1, 0.1), (2, 2, 0.7), (3, 3, 9)")
        val query = "SELECT grp, SUM(val) AS total FROM busy WHERE kind = 1 OR kind = 2 GROUP BY grp"
        val result = parser.generate(query, "busy_lightning")
        executeSQL(result.lightningTable)

        BackfillService(chunkSize = 1, threadCount = 1)
            .backfill(result.backfillContext, result.triggers.values.toList()) { completed, _ ->
                if (completed == 1) executeSQL("DELETE FROM busy WHERE grp = 2")
            }
        assertEquals(listOf(listOf("1")), rows("SELECT grp FROM busy_lightning"))

        executeSQL("DELETE FROM busy WHERE id = 1")
        executeSQL("DELETE FROM busy WHERE id = 2")
        executeSQL("DELETE FROM busy WHERE id = 3")
        assertEquals(emptyList<List<String?>>(), rows("SELECT grp FROM busy_lightning"))
    }

    @Test
    fun `groups whose total is zero are kept`() {
        val query = "SELECT user_id, SUM(cost) AS total FROM transactions GROUP BY user_id"
        executeSQL("UPDATE transactions SET cost = IF(id = 9, 5, -5) WHERE user_id = 3")
        executeSQL("INSERT INTO transactions (user_id, type, service, cost) VALUES (3, 'DEBIT', 'CALL', 1.00)")
        val result = parser.generate(query)
        executeSQL(result.lightningTable)
        BackfillService().backfill(result.backfillContext, result.triggers.values.toList())

        executeSQL("DELETE FROM transactions WHERE user_id = 3 AND cost = 1.00")

        assertEquals(rows(query), rows("SELECT user_id, total FROM transactions_user_id_lightning"))
    }

    @TestFactory
    fun `stays correct under a mix of concurrent writes`() =
        listOf("INT AUTO_INCREMENT", "UUID DEFAULT UUID_v7()", "UUID DEFAULT UUID_v4()").map { key ->
            dynamicTest(key) {
                dropTables()
                executeSQL("CREATE TABLE busy (id $key PRIMARY KEY, grp INT NOT NULL, cost DECIMAL(10, 2) NOT NULL)")
                executeSQL("INSERT INTO busy (grp, cost) SELECT seq % 40, seq % 17 FROM seq_1_to_4000")
                val ids = rows("SELECT id FROM busy").map { it.single()!! }
                val query = "SELECT grp, SUM(cost) AS total FROM busy GROUP BY grp"
                val result = parser.generate(query, "busy_lightning")
                executeSQL(result.lightningTable)

                val running = AtomicBoolean(true)
                val writes = AtomicInteger()
                val writers = (1..4).map { seed -> thread { writeRandomly(ids, Random(seed), running, writes) } }
                val writesDuringBackfill =
                    try {
                        BackfillService(chunkSize = 40, threadCount = 4)
                            .backfill(result.backfillContext, result.triggers.values.toList())
                        writes.get()
                    } finally {
                        running.set(false)
                        writers.forEach { it.join() }
                    }

                assertTrue(writesDuringBackfill > 50, "Only $writesDuringBackfill writes ran during the backfill")
                assertEquals(rows(query), rows("SELECT grp, total FROM busy_lightning"))
            }
        }

    private fun writeRandomly(
        ids: List<String>,
        random: Random,
        running: AtomicBoolean,
        writes: AtomicInteger,
    ) {
        connect().use { connection ->
            connection.createStatement().use { statement ->
                while (running.get()) {
                    val id = ids.random(random)
                    val sql =
                        when (random.nextInt(4)) {
                            0 -> "INSERT INTO busy (grp, cost) VALUES (${random.nextInt(45)}, ${random.nextInt(20)})"
                            1 -> "UPDATE busy SET cost = ${random.nextInt(20)} WHERE id = '$id'"
                            2 -> "UPDATE busy SET grp = ${random.nextInt(45)} WHERE id = '$id'"
                            else -> "DELETE FROM busy WHERE id = '$id'"
                        }
                    try {
                        statement.execute(sql)
                        writes.incrementAndGet()
                    } catch (_: SQLException) {
                        // A deadlock rolls the whole write back, so the tables still agree.
                    }
                }
            }
        }
    }

    // On MariaDB 11.6 and newer, a chunk used to fail when any of its groups changed while it ran.
    @Test
    fun `chunks with many groups succeed while the application keeps writing`() {
        executeSQL("CREATE OR REPLACE TABLE many_groups (id INT PRIMARY KEY, grp INT NOT NULL, cost DECIMAL(10, 2) NOT NULL)")
        try {
            executeSQL("INSERT INTO many_groups SELECT seq, (seq * 7919) % 10000, 1.50 FROM seq_1_to_200000")
            val query = "SELECT grp, SUM(cost) AS total FROM many_groups GROUP BY grp"
            val result = parser.generate(query, "many_groups_lightning")
            executeSQL(result.lightningTable)

            val running = AtomicBoolean(true)
            val writer =
                thread {
                    connect().use { connection ->
                        connection.prepareStatement("UPDATE many_groups SET cost = cost + 1 WHERE id = ?").use { statement ->
                            val random = Random(1)
                            while (running.get()) {
                                statement.setInt(1, random.nextInt(1, 200_001))
                                try {
                                    statement.executeUpdate()
                                } catch (_: SQLException) {
                                    // A deadlock rolls the whole write back, so the tables still agree.
                                }
                            }
                        }
                    }
                }
            try {
                BackfillService().backfill(result.backfillContext, result.triggers.values.toList())
            } finally {
                running.set(false)
                writer.join()
            }

            assertEquals(rows(query), rows("SELECT grp, total FROM many_groups_lightning"))
        } finally {
            executeSQL("DROP TABLE IF EXISTS many_groups, many_groups_lightning")
        }
    }

    // On a huge table, a transaction that stays open for the whole backfill would slow the server down more and more.
    @Test
    fun `keeps no transaction open between chunks`() {
        val query = "SELECT user_id, SUM(cost) AS total FROM transactions GROUP BY user_id"
        val result = parser.generate(query)
        executeSQL(result.lightningTable)

        BackfillService(chunkSize = 2, threadCount = 1)
            .backfill(result.backfillContext, result.triggers.values.toList()) { _, _ ->
                connect().use { connection ->
                    connection.createStatement().use { statement ->
                        statement.execute("SET lock_wait_timeout = 1")
                        // Times out if any transaction that has read the table is still open.
                        statement.execute("LOCK TABLES transactions WRITE")
                        statement.execute("UNLOCK TABLES")
                    }
                }
            }

        assertEquals(rows(query), rows("SELECT user_id, total FROM transactions_user_id_lightning"))
    }

    @Test
    fun `progress ends at the total and only goes up`() {
        val result = parser.generate("SELECT user_id, SUM(cost) AS total FROM transactions GROUP BY user_id")
        executeSQL(result.lightningTable)
        val progress = mutableListOf<Pair<Int, Int>>()

        BackfillService(chunkSize = 3, threadCount = 1)
            .backfill(result.backfillContext, result.triggers.values.toList()) { completed, total -> progress += completed to total }

        assertEquals(listOf(1, 2, 3, 4), progress.map { it.first })
        assertEquals(4 to 4, progress.last())
        assertTrue(progress.dropLast(1).all { (completed, total) -> completed < total }, "$progress")
    }

    @Test
    fun `leaves only the lightning table and its triggers behind`() {
        val result = parser.generate("SELECT user_id, SUM(cost) AS total FROM transactions GROUP BY user_id")
        executeSQL(result.lightningTable)
        // What an interrupted backfill could have left.
        executeSQL("CREATE OR REPLACE TABLE transactions_user_id_lightning_backfill (id INT, lightning_is_counted INT)")

        BackfillService().backfill(result.backfillContext, result.triggers.values.toList())

        assertEquals(
            listOf(listOf("transactions_user_id_lightning")),
            rows("SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name LIKE '%lightning%'"),
        )
        assertEquals(
            result.triggerNames.values.sorted().map { listOf(it) },
            rows("SELECT trigger_name FROM information_schema.triggers WHERE trigger_schema = DATABASE()"),
        )
    }

    @Test
    fun `deleting a lightning table also removes an interrupted backfill`() {
        val service = LightningTablesService()
        service.createLtTables()
        try {
            val query = "SELECT user_id, SUM(cost) AS total FROM transactions GROUP BY user_id"
            val result = parser.generate(query)
            executeSQL(result.lightningTable)
            service.insert(result, query)
            executeSQL("CREATE TABLE transactions_user_id_lightning_backfill (id INT, lightning_is_counted INT)")
            executeSQL(
                "CREATE TRIGGER transactions_user_id_lightning_backfill_insert AFTER INSERT ON transactions " +
                    "FOR EACH ROW INSERT INTO transactions_user_id_lightning_backfill VALUES (NEW.id, 1)",
            )

            assertTrue(service.delete(service.list().single()))

            assertEquals(emptyList<List<String?>>(), rows("SHOW TRIGGERS LIKE 'transactions'", orderBy = ""))
            assertEquals(emptyList<List<String?>>(), rows("SHOW TABLES LIKE '%lightning%'", orderBy = ""))
        } finally {
            executeSQL("DROP TABLE IF EXISTS lt_tables, transactions_user_id_lightning_backfill")
        }
    }

    @Test
    fun `a failed backfill removes its triggers`() {
        val result = parser.generate("SELECT user_id, SUM(cost) AS total FROM transactions GROUP BY user_id")
        executeSQL(result.lightningTable)

        val error =
            assertThrows(IllegalStateException::class.java) {
                BackfillService(chunkSize = 1, threadCount = 2)
                    .backfill(result.backfillContext, result.triggers.values.toList()) { _, _ -> error("stopped halfway") }
            }

        assertEquals("stopped halfway", error.message)
        assertEquals(emptyList<List<String?>>(), rows("SHOW TRIGGERS LIKE 'transactions'", orderBy = ""))
    }

    @Test
    fun `a failed attempt leaves an existing lightning table alone`() {
        val query = "SELECT user_id, SUM(cost) AS total FROM transactions GROUP BY user_id"
        val lightningQuery = "SELECT user_id, total FROM transactions_user_id_lightning"
        val result = parser.generate(query)
        executeSQL(result.lightningTable)
        BackfillService().backfill(result.backfillContext, result.triggers.values.toList())

        assertThrows(Exception::class.java) {
            BackfillService().backfill(result.backfillContext, result.triggers.values.toList())
        }

        executeSQL("UPDATE transactions SET cost = 9.99 WHERE id = 1")
        assertEquals(rows(query), rows(lightningQuery))
    }

    private fun rows(
        query: String,
        orderBy: String = "ORDER BY 1",
    ): List<List<String?>> =
        connect().use { connection ->
            connection.createStatement().use { statement ->
                val rs = statement.executeQuery("$query $orderBy")
                val columns = 1..rs.metaData.columnCount
                buildList { while (rs.next()) add(columns.map { rs.getString(it) }) }
            }
        }
}
