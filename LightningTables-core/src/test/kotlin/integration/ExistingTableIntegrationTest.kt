package com.coderjoe.lightningtables.core.integration

import com.coderjoe.lightningtables.core.services.BackfillService
import com.coderjoe.lightningtables.core.services.LightningTableTriggerGeneratorSqlParser
import com.coderjoe.lightningtables.core.services.LightningTablesService
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

/** Tables that LightningTables did not create must never be emptied or dropped. */
class ExistingTableIntegrationTest : DockerComposeTestBase() {
    private val service = LightningTablesService()
    private val query = "SELECT user_id, SUM(cost) AS total FROM transactions GROUP BY user_id"

    @BeforeEach
    fun createTables() {
        dropTables()
        service.createLtTables()
        listOf("customers", "totals_backfill").forEach {
            executeSQL("CREATE TABLE $it (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)")
            executeSQL("INSERT INTO $it VALUES (1, 'Ada'), (2, 'Bob')")
        }
    }

    @AfterEach
    fun dropTables() {
        listOf("customers", "totals").forEach { table ->
            listOf("insert", "update", "delete").forEach { executeSQL("DROP TRIGGER IF EXISTS ${table}_after_$it") }
        }
        executeSQL("DROP TABLE IF EXISTS customers, totals, totals_backfill, lt_tables")
    }

    private fun createLightningTable(name: String) {
        val result = LightningTableTriggerGeneratorSqlParser().generate(query, name)
        service.createLightningTable(result)
        service.insert(result, query)
        BackfillService().backfill(result.backfillContext, result.triggers.values.toList())
    }

    private fun names(table: String): List<String> =
        connect().use { connection ->
            connection.createStatement().use { statement ->
                val rs = statement.executeQuery("SELECT name FROM $table ORDER BY id")
                buildList { while (rs.next()) add(rs.getString(1)) }
            }
        }

    @Test
    fun `a lightning table cannot take the name of an existing table`() {
        val error = runCatching { createLightningTable("customers") }.exceptionOrNull()

        assertEquals(listOf("Ada", "Bob"), names("customers"))
        assertTrue(error is IllegalStateException && error.message!!.contains("`customers` already exists"), "$error")
        assertTrue(service.list().isEmpty(), "Deleting a registered table would drop it")
    }

    @Test
    fun `creating a lightning table does not replace a table that has the name of its change log`() {
        assertThrows(Exception::class.java) { createLightningTable("totals") }

        assertEquals(listOf("Ada", "Bob"), names("totals_backfill"))
    }

    @Test
    fun `deleting a lightning table does not drop a table that has the name of its change log`() {
        executeSQL("RENAME TABLE totals_backfill TO customers_copy")
        createLightningTable("totals")
        executeSQL("RENAME TABLE customers_copy TO totals_backfill")

        assertTrue(service.delete(service.list().single()))

        assertEquals(listOf("Ada", "Bob"), names("totals_backfill"))
    }
}
