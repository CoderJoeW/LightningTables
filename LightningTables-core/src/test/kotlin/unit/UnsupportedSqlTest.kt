package com.coderjoe.lightningtables.core.unit

import com.coderjoe.lightningtables.core.services.LightningTableTriggerGeneratorSqlParser
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DynamicTest
import org.junit.jupiter.api.DynamicTest.dynamicTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestFactory

/**
 * SQL that a lightning table cannot keep correct must be refused, never silently ignored.
 */
class UnsupportedSqlTest {
    private val parser = LightningTableTriggerGeneratorSqlParser()

    private fun rejects(vararg cases: Pair<String, String>): List<DynamicTest> =
        cases.map { (query, expected) ->
            dynamicTest(query) {
                val error = assertThrows(IllegalArgumentException::class.java) { parser.generate(query) }
                assertTrue(error.message!!.contains(expected), "Expected \"$expected\" in: ${error.message}")
            }
        }

    @TestFactory
    fun `rejects clauses that change the result`() =
        rejects(
            "SELECT COUNT(*) FROM transactions JOIN users ON users.id = transactions.user_id" to "JOIN",
            "SELECT COUNT(*) FROM transactions, users" to "JOIN",
            "SELECT COUNT(*) FROM transactions HAVING COUNT(*) > 5" to "HAVING",
            "SELECT COUNT(*) FROM transactions LIMIT 1" to "LIMIT",
            "SELECT COUNT(*) FROM transactions ORDER BY 1" to "ORDER BY",
            "SELECT DISTINCT COUNT(*) FROM transactions" to "DISTINCT",
            "SELECT SUM(DISTINCT cost) FROM transactions" to "DISTINCT",
            "SELECT user_id, COUNT(*) FROM transactions GROUP BY user_id WITH ROLLUP" to "ROLLUP",
            "SELECT COUNT(*) FROM transactions PARTITION (p0)" to "PARTITION",
        )

    @TestFactory
    fun `rejects data from outside the base table`() =
        rejects(
            "SELECT COUNT(*) FROM otherdb.transactions" to "otherdb",
            "SELECT COUNT(*) FROM transactions WHERE user_id IN (SELECT id FROM users)" to "Subqueries",
            "SELECT COUNT(*) FROM transactions WHERE EXISTS (SELECT 1 FROM users)" to "Subqueries",
            "WITH t AS (SELECT 1) SELECT COUNT(*) FROM t" to "Subqueries",
        )

    @TestFactory
    fun `rejects expressions whose value changes without the row changing`() =
        rejects(
            "SELECT COUNT(*) FROM transactions WHERE created_at > NOW() - INTERVAL 1 DAY" to "NOW",
            "SELECT COUNT(*) FROM transactions WHERE created_at > now()" to "NOW",
            "SELECT COUNT(*) FROM transactions WHERE created_at > CURRENT_DATE" to "CURRENT_DATE",
            "SELECT COUNT(*) FROM transactions WHERE created_at > UTC_TIMESTAMP" to "UTC_TIMESTAMP",
            "SELECT COUNT(*) FROM transactions WHERE cost > RAND()" to "RAND",
            "SELECT COUNT(*) FROM transactions WHERE UNIX_TIMESTAMP() > 5" to "UNIX_TIMESTAMP",
            "SELECT COUNT(*) FROM transactions WHERE cost > @minimum" to "variables",
        )

    @TestFactory
    fun `rejects anything else that would be dropped`() =
        rejects(
            "SELECT COUNT(*) FROM transactions FOR UPDATE" to "not supported",
            "SELECT COUNT(*) FROM transactions WINDOW w AS (ORDER BY id)" to "not supported",
            "SELECT COUNT(*) FROM transactions; SELECT COUNT(*) FROM users" to "one statement",
            "SELECT COUNT(*) FROM transactions WHERE CONVERT(cost, SIGNED) = 1" to "CAST",
        )

    @TestFactory
    fun `accepts harmless variations`() =
        listOf(
            "SELECT COUNT(*) FROM transactions;",
            "SELECT COUNT(*) FROM transactions ; ;\n",
            "SELECT COUNT(*) FROM transactions -- all rows",
            "SELECT COUNT(*) FROM transactions USE INDEX (idx_user)",
            "SELECT COUNT(*) FROM transactions WHERE note = 'NOW() @home'",
            "SELECT COUNT(*) FROM transactions WHERE UNIX_TIMESTAMP(created_at) > 5",
            "SELECT COUNT(*) FROM transactions WHERE `now` = 1 AND rand = 2",
            "SELECT COUNT(*) FROM transactions WHERE CONVERT(note USING utf8mb4) = 'x'",
        ).map { query ->
            dynamicTest(query) { assertEquals("transactions", parser.generate(query).backfillContext.baseTableName) }
        }

    @Test
    fun `rejects a blank query`() {
        assertThrows(IllegalArgumentException::class.java) { parser.generate("  ") }
    }
}
