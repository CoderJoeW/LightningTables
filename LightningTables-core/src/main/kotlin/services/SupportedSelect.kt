package com.coderjoe.lightningtables.core.services

import net.sf.jsqlparser.parser.CCJSqlParser
import net.sf.jsqlparser.parser.CCJSqlParserConstants
import net.sf.jsqlparser.parser.CCJSqlParserTreeConstants
import net.sf.jsqlparser.parser.CCJSqlParserUtil
import net.sf.jsqlparser.parser.SimpleNode
import net.sf.jsqlparser.parser.Token
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.schema.Table
import net.sf.jsqlparser.statement.Statement
import net.sf.jsqlparser.statement.select.PlainSelect
import net.sf.jsqlparser.statement.select.Select

/**
 * A SELECT that a lightning table can keep correct using only triggers on the base table.
 *
 * [parse] refuses everything else: a clause that is silently ignored leads to wrong totals.
 */
internal class SupportedSelect private constructor(
    private val sql: String,
    val select: PlainSelect,
) {
    /**
     * The WHERE condition with plain column names, or with every column read from [rowReference]
     * (`OLD` or `NEW`) for use in a trigger. Null when the query has no WHERE clause.
     */
    fun whereClause(rowReference: String? = null): String? {
        // Renaming columns changes the syntax tree, so work on a fresh one.
        val parsed = ParsedSql.of(sql)
        parsed.nodes(CCJSqlParserTreeConstants.JJTCOLUMN)
            .mapNotNull { it.jjtGetValue() as? Column }
            // The parser reads "text" as a column, but in MariaDB it is a string.
            .filterNot { it.columnName.startsWith('"') }
            .forEach { column ->
                column.table = rowReference?.let { Table(it) }
                column.columnName = "`${column.unquotedColumnName}`"
            }
        return (parsed.statement as PlainSelect).where?.toString()
    }

    companion object {
        private const val SUPPORTED_QUERIES =
            "Lightning tables support SUM(column) and COUNT(*) on one table, with optional WHERE and GROUP BY."

        /** Always change between calls, and can be written without parentheses. */
        private val VOLATILE_KEYWORDS =
            setOf(
                "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER", "CURRENT_ROLE",
                "LOCALTIME", "LOCALTIMESTAMP", "UTC_DATE", "UTC_TIME", "UTC_TIMESTAMP",
            )

        /** Depend on the time, the session or chance, not on the row. Also valid as column names. */
        private val VOLATILE_FUNCTIONS =
            setOf(
                "NOW", "SYSDATE", "CURDATE", "CURTIME", "RAND", "UUID", "UUID_SHORT", "UUID_V4", "UUID_V7",
                "USER", "SESSION_USER", "SYSTEM_USER", "CONNECTION_ID", "LAST_INSERT_ID",
            )

        fun parse(query: String): SupportedSelect {
            val sql = query.trimEnd { it.isWhitespace() || it == ';' }
            val parsed = ParsedSql.of(sql)

            require(parsed.statement is Select) { "Query must be a SELECT statement." }
            require(parsed.isSingleStatement) { "Only one statement can be used at a time." }
            require(parsed.nodes(CCJSqlParserTreeConstants.JJTPLAINSELECT).size <= 1) {
                "Subqueries, UNION and WITH are not supported: changes to the other data would be missed."
            }
            val select = parsed.statement as? PlainSelect
            requireNotNull(select) { "Only simple SELECT queries are supported." }

            rejectUnsupportedClauses(select)
            rejectUnsupportedExpressions(parsed)
            return SupportedSelect(sql, select)
        }

        private fun rejectUnsupportedClauses(select: PlainSelect) {
            val table = select.fromItem as? Table
            require(table?.schemaName == null) {
                "Table prefix \"${table?.schemaName}\" is not supported. " +
                    "Connect to that database and use the table name on its own."
            }

            val unsupported =
                listOf(
                    "JOIN" to !select.joins.isNullOrEmpty(),
                    "PARTITION" to (table?.alias?.aliasColumns != null),
                    "DISTINCT" to (select.distinct != null),
                    "WITH ROLLUP" to (select.groupBy?.isMysqlWithRollup == true),
                    "HAVING" to (select.having != null),
                    "ORDER BY" to !select.orderByElements.isNullOrEmpty(),
                    "LIMIT" to (select.limit != null),
                )
            unsupported.firstOrNull { (_, isUsed) -> isUsed }?.let { (clause, _) ->
                throw IllegalArgumentException("$clause is not supported. $SUPPORTED_QUERIES")
            }

            // Catches every clause not named above: rebuild the query from the parts we use and compare.
            val understood =
                PlainSelect().apply {
                    selectItems = select.selectItems
                    fromItem = select.fromItem
                    where = select.where
                    setGroupByElement(select.groupBy)
                }
            require(understood.toString() == select.toString()) {
                "Part of this query is not supported. $SUPPORTED_QUERIES"
            }
        }

        private fun rejectUnsupportedExpressions(parsed: ParsedSql) {
            parsed.tokens(parsed.root).forEach { token ->
                val word = token.image.uppercase()
                val isCall = token.next?.image == "("
                val isVolatile =
                    word in VOLATILE_KEYWORDS ||
                        (isCall && word in VOLATILE_FUNCTIONS) ||
                        (isCall && word == "UNIX_TIMESTAMP" && token.next.next?.image == ")")

                require(!isVolatile) {
                    "$word is not supported: its value changes without the row changing, so the totals would drift."
                }
                require(!word.startsWith("@")) {
                    "User and system variables are not supported: their value differs between connections."
                }
            }

            // The parser keeps the value of CONVERT(value, type) as plain text, so its columns cannot be renamed.
            // CONVERT(value USING charset) is fine, and always ends with: USING charset )
            parsed.nodes(CCJSqlParserTreeConstants.JJTTRANSCODINGFUNCTION).forEach { conversion ->
                val beforeCharset = parsed.tokens(conversion).takeLast(3).first()
                require(beforeCharset.image.equals("USING", ignoreCase = true)) {
                    "CONVERT(value, type) is not supported. Use CAST(value AS type)."
                }
            }
        }
    }
}

/** JSqlParser's result together with its syntax tree, which lists every column, wherever it is used. */
private class ParsedSql(
    val statement: Statement?,
    private val parser: CCJSqlParser,
) {
    val isSingleStatement: Boolean
        get() = parser.getToken(1).kind == CCJSqlParserConstants.EOF

    val root: SimpleNode
        get() = parser.astRoot as SimpleNode

    fun nodes(type: Int): List<SimpleNode> = descendants(root).filter { it.id == type }.toList()

    fun tokens(node: SimpleNode): List<Token> {
        val last = node.jjtGetLastToken()
        return generateSequence(node.jjtGetFirstToken()) { token -> token.next.takeIf { token !== last } }.toList()
    }

    private fun descendants(node: SimpleNode): Sequence<SimpleNode> =
        sequence {
            yield(node)
            for (i in 0 until node.jjtGetNumChildren()) yieldAll(descendants(node.jjtGetChild(i) as SimpleNode))
        }

    companion object {
        fun of(sql: String): ParsedSql {
            lateinit var parser: CCJSqlParser
            val statement =
                try {
                    CCJSqlParserUtil.parse(sql) { parser = it }
                } catch (e: Exception) {
                    throw IllegalArgumentException("Failed to parse SQL: ${e.message}", e)
                }
            requireNotNull(statement) { "Query must be a SELECT statement." }
            return ParsedSql(statement, parser)
        }
    }
}
