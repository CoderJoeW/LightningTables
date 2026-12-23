package com.coderjoe.lightningtables.core.unit

import com.coderjoe.lightningtables.core.services.LightningTableTriggerGeneratorSqlParser
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

/**
 * The WHERE clause ends up in two places: the trigger predicates (with OLD/NEW references)
 * and the backfill query (with plain column names). Both must select the same rows.
 *
 * Queries here use COUNT(*) without GROUP BY so that no database is needed.
 */
class WhereClauseTest {
    private fun generate(query: String) = LightningTableTriggerGeneratorSqlParser().generate(query)

    private fun predicate(
        query: String,
        trigger: String = "insert",
    ): String {
        val sql = generate(query).triggers.getValue(trigger)
        return Regex("IF (.*) THEN").find(sql)!!.groupValues[1]
    }

    private fun predicateFor(where: String) = predicate("SELECT COUNT(*) FROM transactions WHERE $where")

    @Test
    fun `no WHERE matches every row`() {
        val query = "SELECT COUNT(*) FROM transactions"

        assertEquals("1", predicate(query))
        assertEquals(null, generate(query).backfillContext.whereClause)
    }

    @Test
    fun `columns reference NEW on insert and OLD on delete`() {
        val query = "SELECT COUNT(*) FROM transactions WHERE type = 'DEBIT' AND service = 'CALL'"

        assertEquals("(NEW.`type` = 'DEBIT' AND NEW.`service` = 'CALL')", predicate(query, "insert"))
        assertEquals("(OLD.`type` = 'DEBIT' AND OLD.`service` = 'CALL')", predicate(query, "delete"))
        assertEquals("`type` = 'DEBIT' AND `service` = 'CALL'", generate(query).backfillContext.whereClause)
    }

    @Test
    fun `decimal literals are unchanged`() {
        assertEquals("(NEW.`cost` > 10.50)", predicateFor("cost > 10.50"))
    }

    @Test
    fun `string literals containing spaces are unchanged`() {
        assertEquals("(NEW.`name` = 'John Smith')", predicateFor("name = 'John Smith'"))
    }

    @Test
    fun `string literals containing dots are unchanged`() {
        assertEquals("(NEW.`email` = 'joe@example.com')", predicateFor("email = 'joe@example.com'"))
    }

    @Test
    fun `string literals containing SQL keywords are unchanged`() {
        assertEquals("(NEW.`note` = 'a GROUP BY b')", predicateFor("note = 'a GROUP BY b'"))
    }

    @Test
    fun `double-quoted strings are literals, as in MariaDB`() {
        assertEquals("(NEW.`name` = \"John Smith\")", predicateFor("name = \"John Smith\""))
    }

    @Test
    fun `WHERE on its own line without GROUP BY is kept`() {
        val query = "SELECT COUNT(*)\nFROM transactions\nWHERE type = 'DEBIT'"

        assertEquals("(NEW.`type` = 'DEBIT')", predicate(query))
        assertEquals("`type` = 'DEBIT'", generate(query).backfillContext.whereClause)
    }

    @Test
    fun `columns inside function arguments are referenced`() {
        assertEquals("(COALESCE(NEW.`status`, NEW.`type`) = 'open')", predicateFor("COALESCE(status, type) = 'open'"))
    }

    @Test
    fun `columns inside CASE are referenced`() {
        assertEquals(
            "(CASE WHEN NEW.`a` = 1 THEN NEW.`b` ELSE NEW.`c` END = 2)",
            predicateFor("CASE WHEN a = 1 THEN b ELSE c END = 2"),
        )
    }

    @Test
    fun `columns with a COLLATE modifier are referenced`() {
        assertEquals("(NEW.`name` COLLATE utf8mb4_bin = 'x')", predicateFor("name COLLATE utf8mb4_bin = 'x'"))
    }

    @Test
    fun `table and alias qualifiers are removed`() {
        val query = "SELECT COUNT(*) FROM transactions t WHERE t.type = 'DEBIT' AND `t`.`cost` > 1.5"

        assertEquals("(NEW.`type` = 'DEBIT' AND NEW.`cost` > 1.5)", predicate(query))
        assertEquals("`type` = 'DEBIT' AND `cost` > 1.5", generate(query).backfillContext.whereClause)
    }
}
