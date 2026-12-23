package com.coderjoe.lightningtables.core.services

import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import java.sql.Connection

/**
 * The primary key of a base table. Its values are passed around as SQL literals, because those
 * compare exactly for every supported type.
 */
internal class PrimaryKey private constructor(
    name: String,
    type: String,
) {
    val column = "`$name`"

    /** SQL that selects the key as a literal. */
    val asLiteral =
        when (type) {
            in INTEGER_TYPES -> column
            in BINARY_TYPES -> "CONCAT('X''', HEX($column), '''')"
            else -> "QUOTE($column)"
        }

    companion object {
        private val INTEGER_TYPES = setOf("tinyint", "smallint", "mediumint", "int", "bigint")
        private val BINARY_TYPES = setOf("binary", "varbinary")
        private val TEXT_TYPES = setOf("uuid", "char", "varchar")

        fun of(tableName: String): PrimaryKey {
            val columns =
                transaction {
                    val connection = this.connection.connection as Connection
                    connection.prepareStatement(
                        """
                        SELECT COLUMN_NAME, DATA_TYPE
                        FROM INFORMATION_SCHEMA.COLUMNS
                        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_KEY = 'PRI'
                        """.trimIndent(),
                    ).use { statement ->
                        statement.setString(1, tableName)
                        val rs = statement.executeQuery()
                        buildList { while (rs.next()) add(rs.getString("COLUMN_NAME") to rs.getString("DATA_TYPE").lowercase()) }
                    }
                }

            check(columns.size == 1) { "Expected a single-column primary key on `$tableName`, found ${columns.size}." }
            val (name, type) = columns.single()
            check(type in INTEGER_TYPES + BINARY_TYPES + TEXT_TYPES) {
                "Primary key `$name` on `$tableName` has type $type. Supported types are integers and UUIDs " +
                    "(UUID, CHAR, VARCHAR, BINARY or VARBINARY columns)."
            }
            return PrimaryKey(name, type)
        }
    }
}
