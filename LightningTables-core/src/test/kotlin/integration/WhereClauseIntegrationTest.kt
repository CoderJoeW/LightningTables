package com.coderjoe.lightningtables.core.integration

import com.coderjoe.lightningtables.core.services.BackfillService
import com.coderjoe.lightningtables.core.services.LightningTableTriggerGeneratorSqlParser
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DynamicTest
import org.junit.jupiter.api.DynamicTest.dynamicTest
import org.junit.jupiter.api.TestFactory

/**
 * Filtered lightning tables must match the original query after the backfill and after every kind of write.
 */
class WhereClauseIntegrationTest : DockerComposeTestBase() {
    @TestFactory
    fun `grouped summary matches the original query`() =
        forEachFilter(
            "WHERE cost > 1.50",
            "WHERE type = 'DEBIT' OR service = 'SMS'",
            "WHERE type = \"DEBIT\"",
            "WHERE t.service IN ('CALL', 'DATA') AND NOT (t.cost BETWEEN 2.00 AND 4.50)",
            "WHERE COALESCE(service, type) = 'CALL'",
            "WHERE CASE WHEN type = 'DEBIT' THEN cost ELSE 0 END > 1.50",
            "WHERE service COLLATE utf8mb4_bin = 'CALL'",
            "WHERE CAST(cost AS DECIMAL(10, 1)) >= 4.0",
        ) { where ->
            assertStaysInSync(
                query = "SELECT user_id, SUM(cost) AS total, COUNT(*) AS n\nFROM transactions t\n$where\nGROUP BY user_id",
                lightningQuery = "SELECT user_id, total, n FROM transactions_user_id_lightning",
            )
        }

    @TestFactory
    fun `ungrouped summary matches the original query`() =
        forEachFilter("WHERE cost > 1.50", "WHERE type = 'DEBIT' OR service = 'SMS'") { where ->
            assertStaysInSync(
                query = "SELECT SUM(cost) AS total, COUNT(*) AS n\nFROM transactions\n$where",
                lightningQuery = "SELECT total, n FROM transactions_lightning",
            )
        }

    private fun forEachFilter(
        vararg filters: String,
        test: (String) -> Unit,
    ): List<DynamicTest> =
        filters.map { where ->
            dynamicTest(where) {
                // @BeforeEach runs once per factory, not once per dynamic test.
                cleanupBeforeTest()
                test(where)
            }
        }

    private fun assertStaysInSync(
        query: String,
        lightningQuery: String,
    ) {
        val result = LightningTableTriggerGeneratorSqlParser().generate(query)
        executeSQL(result.lightningTable)
        BackfillService(chunkSize = 3, threadCount = 1).backfill(result.backfillContext, result.triggers.values.toList())
        assertTrue(rows(query).isNotEmpty(), "The filter should match some seed rows")
        assertEquals(rows(query), rows(lightningQuery), "after backfill")

        listOf(
            "INSERT INTO transactions (user_id, type, service, cost) VALUES (3, 'DEBIT', 'CALL', 20.00), (2, 'CREDIT', 'DATA', 1.25)",
            "UPDATE transactions SET cost = 1.40 WHERE user_id = 1 AND service = 'DATA'",
            "UPDATE transactions SET cost = 7.75, type = 'CREDIT' WHERE user_id = 2 AND service = 'CALL'",
            "UPDATE transactions SET user_id = 3 WHERE user_id = 2 AND service = 'SMS'",
            "DELETE FROM transactions WHERE user_id = 1 AND type = 'DEBIT'",
        ).forEach { write ->
            executeSQL(write)
            assertEquals(rows(query), rows(lightningQuery), "after: $write")
        }
    }

    private fun rows(query: String): List<List<String?>> =
        connect().use { connection ->
            connection.createStatement().use { statement ->
                val rs = statement.executeQuery("$query ORDER BY 1")
                val columns = 1..rs.metaData.columnCount
                buildList { while (rs.next()) add(columns.map { rs.getString(it) }) }
            }
        }
}
