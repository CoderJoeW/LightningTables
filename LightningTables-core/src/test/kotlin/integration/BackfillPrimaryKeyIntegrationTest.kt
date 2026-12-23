package com.coderjoe.lightningtables.core.integration

import com.coderjoe.lightningtables.core.services.BackfillService
import com.coderjoe.lightningtables.core.services.LightningTableTriggerGeneratorSqlParser
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.DynamicTest.dynamicTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestFactory

/**
 * The backfill walks the base table in primary key order, whatever type that key has.
 * None of these tables has an `updated_at` column: the backfill does not need one.
 */
class BackfillPrimaryKeyIntegrationTest : DockerComposeTestBase() {
    private val query = "SELECT user_id, SUM(cost) AS total, COUNT(*) AS n FROM keyed GROUP BY user_id"
    private val lightningQuery = "SELECT user_id, total, n FROM keyed_lightning"

    @AfterEach
    fun dropTables() {
        executeSQL("DROP TABLE IF EXISTS keyed, keyed_lightning")
        executeSQL("DELETE FROM uuid_transactions")
        executeSQL("DELETE FROM uuid_users")
        executeSQL("DROP TABLE IF EXISTS uuid_transactions_user_id_lightning")
        listOf("insert", "update", "delete").forEach {
            executeSQL("DROP TRIGGER IF EXISTS uuid_transactions_user_id_lightning_after_$it")
        }
    }

    private fun backfill(
        query: String,
        lightningTable: String? = null,
    ) {
        val result = LightningTableTriggerGeneratorSqlParser().generate(query, lightningTable)
        executeSQL(result.lightningTable)
        BackfillService(chunkSize = 7, threadCount = 2).backfill(result.backfillContext, result.triggers.values.toList())
    }

    @TestFactory
    fun `supports integer and UUID primary keys`() =
        listOf(
            Triple("INT with gaps and negative values", "INT", "CAST(seq AS SIGNED) * 3 - 40"),
            Triple("sparse BIGINT UNSIGNED", "BIGINT UNSIGNED", "18446744073709551615 - seq * 1000000000000"),
            Triple("UUID v7", "UUID", "UUID_v7()"),
            Triple("UUID v4", "UUID", "UUID_v4()"),
            Triple("UUID v1", "UUID", "UUID()"),
            Triple("UUID stored as CHAR(36)", "CHAR(36)", "UUID_v4()"),
            Triple("UUID stored as BINARY(16)", "BINARY(16)", "RANDOM_BYTES(16)"),
        ).map { (name, type, value) ->
            dynamicTest(name) {
                dropTables()
                executeSQL("CREATE TABLE keyed (id $type PRIMARY KEY, user_id INT NOT NULL, cost DECIMAL(10, 2) NOT NULL)")
                executeSQL("INSERT INTO keyed SELECT $value, seq % 4, seq FROM seq_1_to_50")

                backfill(query, "keyed_lightning")
                assertEquals(rows(query), rows(lightningQuery), "after backfill")

                executeSQL("UPDATE keyed SET cost = cost + 1, user_id = 3 WHERE user_id = 1")
                executeSQL("DELETE FROM keyed WHERE user_id = 2")
                assertEquals(rows(query), rows(lightningQuery), "after writes")
            }
        }

    @Test
    fun `supports UUID foreign keys as group columns`() {
        val query = "SELECT user_id, SUM(cost) AS total FROM uuid_transactions GROUP BY user_id"
        val lightningQuery = "SELECT user_id, total FROM uuid_transactions_user_id_lightning"
        executeSQL("INSERT INTO uuid_users (first_name, last_name) VALUES ('Ada', 'A'), ('Bea', 'B'), ('Cy', 'C')")
        executeSQL(
            "INSERT INTO uuid_transactions (user_id, type, service, cost) " +
                "SELECT id, 'DEBIT', 'CALL', seq FROM uuid_users, seq_1_to_10",
        )

        backfill(query)
        assertEquals(3, rows(lightningQuery).size)
        assertEquals(rows(query), rows(lightningQuery), "after backfill")

        executeSQL("DELETE FROM uuid_transactions WHERE cost > 4")
        assertEquals(rows(query), rows(lightningQuery), "after delete")
    }

    @TestFactory
    fun `group columns can have any type`() =
        listOf(
            "BOOLEAN" to "seq % 2",
            "BIT(1)" to "seq % 2",
            "BIGINT UNSIGNED" to "18446744073709551615 - seq % 3",
            "DECIMAL(20, 5)" to "seq % 3 + 0.12345",
            "DATE" to "DATE '2024-02-29' + INTERVAL seq % 3 DAY",
            "DATETIME(6)" to "TIMESTAMP '2024-01-01 01:02:03.000456' + INTERVAL seq % 3 DAY",
            "TIME" to "SEC_TO_TIME(-90000 * CAST(seq % 3 AS SIGNED))",
            "YEAR" to "1999 + seq % 3",
            "ENUM('a', 'b')" to "1 + seq % 2",
            "VARCHAR(20)" to "CONCAT('héß 😀 ''', seq % 3)",
            "BINARY(16)" to "UNHEX(MD5(seq % 3))",
            "VARCHAR(20) COLLATE utf8mb4_bin" to "IF(seq % 2, 'a', 'A')",
            "VARCHAR(20) CHARACTER SET latin1" to "IF(seq % 2, 'é', 'x')",
            "CHAR(36)" to "CONCAT('0194a2a3-be61-7f1c-a811-3f29b1f5e11', seq % 3)",
        ).map { (type, value) ->
            dynamicTest(type) {
                dropTables()
                executeSQL("CREATE TABLE keyed (id INT PRIMARY KEY, grp $type NOT NULL, cost DECIMAL(10, 2) NOT NULL)")
                executeSQL("INSERT INTO keyed SELECT seq, $value, seq FROM seq_1_to_30")

                backfill("SELECT grp, SUM(cost) AS total FROM keyed GROUP BY grp", "keyed_lightning")

                val original = "SELECT HEX(grp), SUM(cost) FROM keyed GROUP BY grp"
                assertTrue(rows(original).size > 1)
                assertEquals(rows(original), rows("SELECT HEX(grp), total FROM keyed_lightning"))

                executeSQL("DELETE FROM keyed WHERE grp = (SELECT grp FROM (SELECT grp FROM keyed WHERE id = 1) AS first_row)")
                executeSQL("UPDATE keyed SET cost = cost + 1")
                assertEquals(rows(original), rows("SELECT HEX(grp), total FROM keyed_lightning"), "after writes")
            }
        }

    @TestFactory
    fun `refuses primary keys it cannot walk in order`() =
        listOf(
            "a INT, b INT, PRIMARY KEY (a, b)" to "found 2",
            "a INT" to "found 0",
            "a DOUBLE PRIMARY KEY" to "double",
        ).map { (columns, reason) ->
            dynamicTest(columns) {
                dropTables()
                executeSQL("CREATE TABLE keyed ($columns, user_id INT NOT NULL, cost DECIMAL(10, 2) NOT NULL)")

                val error = assertThrows(IllegalStateException::class.java) { backfill(query, "keyed_lightning") }

                assertTrue(error.message!!.contains(reason), error.message)
                assertEquals(emptyList<List<String?>>(), rows("SHOW TRIGGERS LIKE 'keyed'", orderBy = ""))
            }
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
