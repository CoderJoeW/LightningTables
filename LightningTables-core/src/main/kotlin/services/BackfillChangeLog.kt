package com.coderjoe.lightningtables.core.services

import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import java.sql.Connection

/**
 * Remembers what rows looked like before they were changed during a backfill.
 *
 * The lightning table's own triggers subtract a changed row's old values, so the backfill has to add
 * those old values even when it only reads the row after the change. Temporary triggers store them
 * here on the first change to each row. Rows inserted during the backfill are stored as not counted,
 * because the lightning table's triggers have already added them.
 *
 * A change and its log entry commit together, so a single SELECT over the base table and this log
 * always sees every original row exactly once: see [originalRows].
 */
internal class BackfillChangeLog(
    private val context: BackfillContext,
    private val primaryKey: PrimaryKey,
) {
    private val base = "`${context.baseTableName}`"
    private val log = "`${tableName(context.lightningTableName)}`"

    private val columns =
        (context.groupByColumns + context.aggregates.filter { it.func == "SUM" }.map { it.col })
            .map { "`$it`" }
            .filterNot { it.equals(primaryKey.column, ignoreCase = true) }
            .distinctBy { it.lowercase() }

    val createTable: String =
        "CREATE TABLE $log (PRIMARY KEY (${primaryKey.column})) ENGINE=InnoDB " +
            "SELECT ${(listOf(primaryKey.column, "0 AS $IS_COUNTED") + columns).joinToString(", ")} FROM $base LIMIT 0"

    /** Rows after [lastKey] are not part of the backfill, so changes to them are not logged. */
    fun createTriggers(lastKey: String): List<String> {
        val (insert, update, delete) = triggerNames(context.lightningTableName)
        val isCounted = context.oldRowPredicate?.let { "IF($it, 1, 0)" } ?: "1"
        val logOldRow = logStatement("OLD", isCounted, lastKey)
        val logNewRow = logStatement("NEW", "0", lastKey)
        return listOf(
            "CREATE TRIGGER `$insert` AFTER INSERT ON $base FOR EACH ROW BEGIN $logNewRow END",
            // The second statement matters only when the primary key itself changes.
            "CREATE TRIGGER `$update` AFTER UPDATE ON $base FOR EACH ROW BEGIN $logOldRow $logNewRow END",
            "CREATE TRIGGER `$delete` AFTER DELETE ON $base FOR EACH ROW BEGIN $logOldRow END",
        )
    }

    private fun logStatement(
        row: String,
        isCounted: String,
        lastKey: String,
    ): String {
        val key = primaryKey.column
        val names = listOf(key, IS_COUNTED) + columns
        val values = listOf("$row.$key", isCounted) + columns.map { "$row.$it" }
        return "IF $row.$key <= $lastKey THEN " +
            "INSERT INTO $log (${names.joinToString(", ")}) VALUES (${values.joinToString(", ")}) " +
            // Only the first change to a row matters.
            "ON DUPLICATE KEY UPDATE $key = $log.$key; " +
            "END IF;"
    }

    /** The rows that existed when the backfill started, with their original values, for one range of keys. */
    fun originalRows(keyRange: String): String {
        val selected = (listOf(primaryKey.column) + columns).joinToString(", ")
        val filter = context.whereClause?.let { "AND ($it) " }.orEmpty()
        return "SELECT $selected FROM $base WHERE $keyRange $filter" +
            "AND NOT EXISTS (SELECT 1 FROM $log WHERE $log.${primaryKey.column} = $base.${primaryKey.column}) " +
            "UNION ALL SELECT $selected FROM $log WHERE $keyRange AND $IS_COUNTED = 1"
    }

    /** Removes groups that lost their last row before the backfill had added it. */
    val removeEmptyGroups: String =
        context.lightningTableName.let { lightningTable ->
            val sameGroup = context.groupByColumns.map { "`$lightningTable`.`$it` = $log.`$it`" }
            "DELETE `$lightningTable` FROM `$lightningTable` JOIN $log ON ${(sameGroup + "$IS_COUNTED = 1").joinToString(" AND ")} " +
                "WHERE `$lightningTable`.`${context.rowCountColumn}` = 0"
        }

    companion object {
        private const val IS_COUNTED = "`lightning_is_counted`"

        private fun tableName(lightningTableName: String) = "${lightningTableName}_backfill"

        private fun triggerNames(lightningTableName: String) =
            listOf("insert", "update", "delete").map { "${tableName(lightningTableName)}_$it" }

        /** Removes the change log of a finished or interrupted backfill, but not another table that has its name. */
        fun drop(lightningTableName: String) {
            transaction {
                val connection = this.connection.connection as Connection
                val isChangeLog =
                    connection.prepareStatement(
                        """
                        SELECT 1
                        FROM INFORMATION_SCHEMA.COLUMNS
                        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?
                        """.trimIndent(),
                    ).use { statement ->
                        statement.setString(1, tableName(lightningTableName))
                        statement.setString(2, IS_COUNTED.trim('`'))
                        statement.executeQuery().next()
                    }
                if (isChangeLog) {
                    connection.createStatement().use { statement ->
                        // Triggers go first: they write to the table.
                        triggerNames(lightningTableName).forEach { statement.execute("DROP TRIGGER IF EXISTS `$it`") }
                        statement.execute("DROP TABLE `${tableName(lightningTableName)}`")
                    }
                }
            }
        }
    }
}
