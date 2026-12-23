package com.coderjoe.lightningtables.core.services

import net.sf.jsqlparser.expression.Function
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.PlainSelect
import net.sf.jsqlparser.statement.select.SelectItem
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import net.sf.jsqlparser.schema.Table as SqlTable

data class BackfillContext(
    val baseTableName: String,
    val lightningTableName: String,
    val groupByColumns: List<String>,
    val aggregates: List<AggregateInfo>,
    val whereClause: String?,
    /** [whereClause] for use in a trigger, reading the row as it was before the change. */
    val oldRowPredicate: String?,
) {
    /** Holds the number of base table rows in each group. */
    val rowCountColumn: String
        get() = aggregates.rowCountColumn
}

data class TriggerGeneratorResult(
    val lightningTableName: String,
    val lightningTable: String,
    val triggers: Map<String, String>,
    val triggerNames: Map<String, String>,
    val preview: String,
    val backfillContext: BackfillContext,
)

data class AggregateInfo(
    val func: String,
    val col: String,
    val alias: String,
    val isHidden: Boolean = false,
)

private val List<AggregateInfo>.rowCountColumn: String
    get() = first { it.func == "COUNT" }.alias

data class PassColumnInfo(
    val col: String,
    val alias: String,
)

private data class UpsertComponents(
    val keyColumns: List<String>,
    val keyOldExpressions: List<String>,
    val keyNewExpressions: List<String>,
    val newInsertColumns: List<String>,
    val newInsertValues: List<String>,
    val newUpdateExpressions: List<String>,
    val oldInsertColumns: List<String>,
    val oldInsertValues: List<String>,
    val oldUpdateExpressions: List<String>,
)

private data class ParsedQuery(
    val baseTableName: String,
    val whereClause: String?,
    val groupByColumns: List<String>,
    val aggregates: List<AggregateInfo>,
    val passThroughColumns: List<PassColumnInfo>,
)

class LightningTableTriggerGeneratorSqlParser {
    fun generate(
        query: String,
        lightningTable: String? = null,
    ): TriggerGeneratorResult {
        val supportedSelect = SupportedSelect.parse(query)
        val parsedQuery = extractQueryComponents(supportedSelect)

        val columnDefinitions = loadColumnDefinitionsIfNeeded(parsedQuery.baseTableName, parsedQuery.groupByColumns)
        val aggregateColumnTypes = loadAggregateColumnTypes(parsedQuery.baseTableName, parsedQuery.aggregates)
        val lightningTableName = lightningTable ?: generateLightningTableName(parsedQuery.baseTableName, parsedQuery.groupByColumns)
        val tableDdl = buildLightningTableDDL(lightningTableName, columnDefinitions, parsedQuery.aggregates, aggregateColumnTypes)

        val wherePredicates = buildWherePredicates(supportedSelect)
        val upsertComponents = buildUpsertComponents(columnDefinitions, parsedQuery.aggregates)
        val triggers =
            buildTriggers(parsedQuery, lightningTableName, wherePredicates, upsertComponents, aggregateColumnTypes)
        val triggerNames =
            mapOf(
                "insert" to "${lightningTableName}_after_insert",
                "update" to "${lightningTableName}_after_update",
                "delete" to "${lightningTableName}_after_delete",
            )

        return TriggerGeneratorResult(
            lightningTableName = lightningTableName,
            lightningTable = tableDdl,
            triggers = triggers,
            triggerNames = triggerNames,
            preview = formatPreview(tableDdl, triggers),
            backfillContext =
                BackfillContext(
                    baseTableName = parsedQuery.baseTableName,
                    lightningTableName = lightningTableName,
                    groupByColumns = parsedQuery.groupByColumns,
                    aggregates = parsedQuery.aggregates,
                    whereClause = parsedQuery.whereClause,
                    oldRowPredicate = supportedSelect.whereClause("OLD"),
                ),
        )
    }

    private fun extractQueryComponents(supportedSelect: SupportedSelect): ParsedQuery {
        val plainSelect = supportedSelect.select
        val baseTableName = extractBaseTableName(plainSelect)
        val whereClause = supportedSelect.whereClause()
        val groupByColumns = extractGroupByColumns(plainSelect)
        val (aggregates, passThroughColumns) = extractSelectListComponents(plainSelect, groupByColumns)

        return ParsedQuery(baseTableName, whereClause, groupByColumns, aggregates, passThroughColumns)
    }

    private fun extractBaseTableName(plainSelect: PlainSelect): String {
        val fromItem =
            plainSelect.fromItem
                ?: throw IllegalArgumentException("Query must contain FROM clause.")

        if (fromItem !is SqlTable) {
            throw IllegalArgumentException("Exactly one base table is supported.")
        }

        val tableName = fromItem.name
        if (tableName.isNullOrEmpty()) {
            throw IllegalArgumentException("Could not resolve base table name.")
        }

        return tableName
    }

    private fun extractGroupByColumns(plainSelect: PlainSelect): List<String> {
        val groupColumns = mutableListOf<String>()

        plainSelect.groupBy?.let { groupBy ->
            @Suppress("DEPRECATION")
            groupBy.groupByExpressions?.forEach { expr ->
                if (expr is Column) {
                    groupColumns.add(trimIdentifier(expr.columnName))
                } else {
                    throw IllegalArgumentException("Only simple column GROUP BY expressions are supported.")
                }
            }
        }

        return groupColumns
    }

    private fun extractSelectListComponents(
        plainSelect: PlainSelect,
        groupByColumns: List<String>,
    ): Pair<List<AggregateInfo>, List<PassColumnInfo>> {
        val aggregates = mutableListOf<AggregateInfo>()
        val passThroughColumns = mutableListOf<PassColumnInfo>()

        plainSelect.selectItems?.forEach { selectItem ->
            processSelectItem(selectItem, groupByColumns, aggregates, passThroughColumns)
        }

        validateAggregatesPresent(aggregates)
        return Pair(withRowCount(aggregates), passThroughColumns)
    }

    /** Every lightning table counts its rows, so that it knows when a group is empty. */
    private fun withRowCount(aggregates: List<AggregateInfo>): List<AggregateInfo> =
        if (aggregates.any { it.func == "COUNT" }) {
            aggregates
        } else {
            aggregates + AggregateInfo("COUNT", "*", "lightning_row_count", isHidden = true)
        }

    private fun processSelectItem(
        selectItem: Any,
        groupByColumns: List<String>,
        aggregates: MutableList<AggregateInfo>,
        passThroughColumns: MutableList<PassColumnInfo>,
    ) {
        when (selectItem) {
            is SelectItem<*> -> {
                val expression = selectItem.expression
                val alias = selectItem.alias?.name

                when (expression) {
                    is Column -> processColumnExpression(expression, alias, groupByColumns, passThroughColumns)
                    is Function -> processFunctionExpression(expression, alias, aggregates)
                    else -> throw IllegalArgumentException("Unsupported SELECT expression type: ${expression.javaClass.simpleName}")
                }
            }
            else -> throw IllegalArgumentException("Unsupported SELECT item type.")
        }
    }

    private fun processColumnExpression(
        column: Column,
        alias: String?,
        groupByColumns: List<String>,
        passThroughColumns: MutableList<PassColumnInfo>,
    ) {
        val columnName = trimIdentifier(column.columnName)
        if (!groupByColumns.contains(columnName)) {
            throw IllegalArgumentException("Non-aggregate column \"$columnName\" must be included in GROUP BY.")
        }
        passThroughColumns.add(PassColumnInfo(columnName, alias ?: columnName))
    }

    private fun processFunctionExpression(
        function: Function,
        alias: String?,
        aggregates: MutableList<AggregateInfo>,
    ) {
        val functionName = function.name.uppercase()
        validateAggregateFunction(functionName)
        require(!function.isDistinct) { "$functionName(DISTINCT ...) is not supported." }

        val argument = extractAggregateArgument(function)
        validateAggregateArgument(functionName, argument)

        val aggregateAlias = alias ?: generateDefaultAggregateAlias(functionName, argument)
        aggregates.add(AggregateInfo(functionName, argument, aggregateAlias))
    }

    private fun validateAggregateFunction(functionName: String) {
        if (functionName !in listOf("SUM", "COUNT")) {
            throw IllegalArgumentException("Aggregate $functionName is not supported (only SUM, COUNT).")
        }
    }

    private fun extractAggregateArgument(function: Function): String {
        @Suppress("DEPRECATION")
        val parameters = function.parameters?.expressions
        if (parameters.isNullOrEmpty()) {
            throw IllegalArgumentException("Malformed aggregate function.")
        }

        val argument = parameters[0]
        return when {
            argument is Column -> trimIdentifier(argument.columnName)
            argument.toString().trim() == "*" -> "*"
            else -> throw IllegalArgumentException("Unsupported aggregate argument (use column for SUM, * for COUNT).")
        }
    }

    private fun validateAggregateArgument(
        functionName: String,
        argument: String,
    ) {
        if (functionName == "COUNT" && argument != "*") {
            throw IllegalArgumentException("Only COUNT(*) is supported.")
        }
    }

    private fun generateDefaultAggregateAlias(
        functionName: String,
        argument: String,
    ): String {
        return if (functionName == "SUM") "sum_$argument" else "row_count"
    }

    private fun validateAggregatesPresent(aggregates: List<AggregateInfo>) {
        if (aggregates.isEmpty()) {
            throw IllegalArgumentException("At least one aggregate (SUM/COUNT) is required.")
        }
    }

    private data class ColumnMetadata(
        val columnType: String,
        val isNullable: Boolean,
        val collation: String?,
    )

    private fun loadColumnDefinitionsIfNeeded(
        baseTableName: String,
        groupByColumns: List<String>,
    ): Map<String, String> {
        if (groupByColumns.isEmpty()) {
            return emptyMap()
        }

        val metadata = queryColumnMetadata(baseTableName, groupByColumns)
        groupByColumns.forEach { columnName ->
            if (!metadata.containsKey(columnName)) {
                throw IllegalArgumentException("Group-by column `$columnName` not found on `$baseTableName`.")
            }
        }

        return groupByColumns.associateWith { col ->
            val meta = metadata[col]!!
            // Without the same collation, groups could be merged and comparisons with the base table could fail.
            val collation = meta.collation?.let { "COLLATE $it " }.orEmpty()
            "`$col` ${meta.columnType} $collation${if (meta.isNullable) "NULL" else "NOT NULL"}"
        }
    }

    private fun loadAggregateColumnTypes(
        baseTableName: String,
        aggregates: List<AggregateInfo>,
    ): Map<String, String> {
        val sumColumns = aggregates.filter { it.func == "SUM" && it.col != "*" }.map { it.col }
        if (sumColumns.isEmpty()) {
            return emptyMap()
        }

        val metadata = queryColumnMetadata(baseTableName, sumColumns)
        return metadata.mapValues { it.value.columnType }
    }

    private fun queryColumnMetadata(
        tableName: String,
        columnNames: List<String>,
    ): Map<String, ColumnMetadata> {
        return transaction {
            val conn = this.connection.connection as java.sql.Connection
            val databaseName = conn.catalog

            val placeholders = columnNames.joinToString(",") { "?" }
            val sql =
                """
                SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLLATION_NAME
                FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME IN ($placeholders)
                """.trimIndent()

            val statement = conn.prepareStatement(sql)
            statement.use { stmt ->
                stmt.setString(1, databaseName)
                stmt.setString(2, tableName)
                columnNames.forEachIndexed { index, columnName ->
                    stmt.setString(index + 3, columnName)
                }

                val result = mutableMapOf<String, ColumnMetadata>()
                stmt.executeQuery().use { rs ->
                    while (rs.next()) {
                        val columnName = rs.getString("COLUMN_NAME")
                        val columnType = rs.getString("COLUMN_TYPE")
                        val isNullable = rs.getString("IS_NULLABLE") == "YES"
                        result[columnName] = ColumnMetadata(columnType, isNullable, rs.getString("COLLATION_NAME"))
                    }
                }
                result
            }
        }
    }

    private fun generateLightningTableName(
        baseTableName: String,
        groupByColumns: List<String>,
    ): String {
        return if (groupByColumns.isEmpty()) {
            convertToSnakeCase("${baseTableName}_lightning")
        } else {
            convertToSnakeCase("${baseTableName}_${groupByColumns.joinToString("_")}_lightning")
        }
    }

    private fun buildLightningTableDDL(
        lightningTableName: String,
        keyColumnDefinitions: Map<String, String>,
        aggregates: List<AggregateInfo>,
        aggregateColumnTypes: Map<String, String>,
    ): String {
        val (allColumnDefinitions, primaryKeyColumns) =
            if (keyColumnDefinitions.isEmpty()) {
                buildNonGroupedTableStructure(aggregates, aggregateColumnTypes)
            } else {
                buildGroupedTableStructure(keyColumnDefinitions, aggregates, aggregateColumnTypes)
            }

        return formatTableDdl(lightningTableName, allColumnDefinitions, primaryKeyColumns)
    }

    private fun buildNonGroupedTableStructure(
        aggregates: List<AggregateInfo>,
        aggregateColumnTypes: Map<String, String>,
    ): Pair<List<String>, String> {
        val columnDefinitions =
            listOf("`lightning_id` TINYINT UNSIGNED NOT NULL DEFAULT 1") +
                aggregates.map { buildAggregateColumnDefinition(it, aggregateColumnTypes) }
        return Pair(columnDefinitions, "`lightning_id`")
    }

    private fun buildGroupedTableStructure(
        keyColumnDefinitions: Map<String, String>,
        aggregates: List<AggregateInfo>,
        aggregateColumnTypes: Map<String, String>,
    ): Pair<List<String>, String> {
        val columnDefinitions =
            keyColumnDefinitions.values.toList() +
                aggregates.map { buildAggregateColumnDefinition(it, aggregateColumnTypes) }
        val primaryKeyColumns = keyColumnDefinitions.keys.joinToString(",") { "`$it`" }
        return Pair(columnDefinitions, primaryKeyColumns)
    }

    private fun buildAggregateColumnDefinition(
        aggregate: AggregateInfo,
        aggregateColumnTypes: Map<String, String>,
    ): String {
        return if (aggregate.func == "SUM") {
            val columnType = aggregateColumnTypes[aggregate.col] ?: "DECIMAL(38,6)"
            "`${aggregate.alias}` $columnType NOT NULL DEFAULT 0"
        } else if (aggregate.func == "COUNT") {
            // Use signed BIGINT for COUNT to allow negative values in DELETE trigger upserts
            "`${aggregate.alias}` BIGINT NOT NULL DEFAULT 0" + if (aggregate.isHidden) " INVISIBLE" else ""
        } else {
            "`${aggregate.alias}` BIGINT UNSIGNED NOT NULL DEFAULT 0"
        }
    }

    private fun formatTableDdl(
        tableName: String,
        columnDefinitions: List<String>,
        primaryKeyColumns: String,
    ): String {
        // No IF NOT EXISTS: the backfill empties this table, so it must never be one that already existed.
        return """CREATE TABLE `$tableName` (
  ${columnDefinitions.joinToString(",\n  ")},
  PRIMARY KEY ($primaryKeyColumns)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;"""
    }

    private fun buildWherePredicates(select: SupportedSelect): Pair<String, String> {
        fun predicate(rowReference: String) = select.whereClause(rowReference)?.let { "($it)" } ?: "1"
        return Pair(predicate("OLD"), predicate("NEW"))
    }

    private fun buildUpsertComponents(
        columnDefinitions: Map<String, String>,
        aggregates: List<AggregateInfo>,
    ): UpsertComponents {
        val (keyColumns, keyOldExpressions, keyNewExpressions) = buildKeyExpressions(columnDefinitions)
        val (newInsertColumns, newInsertValues, newUpdateExpressions) = buildNewRowExpressions(aggregates)
        val (oldInsertColumns, oldInsertValues, oldUpdateExpressions) = buildOldRowExpressions(aggregates)

        return UpsertComponents(
            keyColumns, keyOldExpressions, keyNewExpressions,
            newInsertColumns, newInsertValues, newUpdateExpressions,
            oldInsertColumns, oldInsertValues, oldUpdateExpressions,
        )
    }

    private fun buildKeyExpressions(columnDefinitions: Map<String, String>): Triple<List<String>, List<String>, List<String>> {
        return if (columnDefinitions.isEmpty()) {
            Triple(listOf("`lightning_id`"), listOf("1"), listOf("1"))
        } else {
            Triple(
                columnDefinitions.keys.map { "`$it`" },
                columnDefinitions.keys.map { "OLD.`$it`" },
                columnDefinitions.keys.map { "NEW.`$it`" },
            )
        }
    }

    private fun buildNewRowExpressions(aggregates: List<AggregateInfo>): Triple<List<String>, List<String>, List<String>> {
        val insertColumns = mutableListOf<String>()
        val insertValues = mutableListOf<String>()
        val updateExpressions = mutableListOf<String>()

        aggregates.forEach { aggregate ->
            val (column, value) = buildNewRowAggregateExpression(aggregate)
            insertColumns.add(column)
            insertValues.add(value)
            updateExpressions.add("$column = $column + VALUES($column)")
        }

        return Triple(insertColumns, insertValues, updateExpressions)
    }

    private fun buildNewRowAggregateExpression(aggregate: AggregateInfo): Pair<String, String> {
        val columnName = "`${aggregate.alias}`"
        val value = if (aggregate.func == "SUM") "NEW.`${aggregate.col}`" else "1"
        return Pair(columnName, value)
    }

    private fun buildOldRowExpressions(aggregates: List<AggregateInfo>): Triple<List<String>, List<String>, List<String>> {
        val insertColumns = mutableListOf<String>()
        val insertValues = mutableListOf<String>()
        val updateExpressions = mutableListOf<String>()

        aggregates.forEach { aggregate ->
            val (column, value) = buildOldRowAggregateExpression(aggregate)
            insertColumns.add(column)
            insertValues.add(value)
            updateExpressions.add("$column = $column + VALUES($column)")
        }

        return Triple(insertColumns, insertValues, updateExpressions)
    }

    private fun buildOldRowAggregateExpression(aggregate: AggregateInfo): Pair<String, String> {
        val columnName = "`${aggregate.alias}`"
        val value = if (aggregate.func == "SUM") "-(OLD.`${aggregate.col}`)" else "-1"
        return Pair(columnName, value)
    }

    private fun buildTriggers(
        parsedQuery: ParsedQuery,
        lightningTableName: String,
        wherePredicates: Pair<String, String>,
        upsertComponents: UpsertComponents,
        aggregateColumnTypes: Map<String, String>,
    ): Map<String, String> {
        val baseTableName = parsedQuery.baseTableName
        val (oldRowPredicate, newRowPredicate) = wherePredicates

        val oldUpsertStatement =
            TriggerGenerator().buildUpsertStatement(
                lightningTableName,
                upsertComponents.keyColumns,
                upsertComponents.keyOldExpressions,
                upsertComponents.oldInsertColumns,
                upsertComponents.oldInsertValues,
                upsertComponents.oldUpdateExpressions,
            )

        val newUpsertStatement =
            TriggerGenerator().buildUpsertStatement(
                lightningTableName,
                upsertComponents.keyColumns,
                upsertComponents.keyNewExpressions,
                upsertComponents.newInsertColumns,
                upsertComponents.newInsertValues,
                upsertComponents.newUpdateExpressions,
            )

        val cleanupStatement =
            buildCleanupStatement(
                parsedQuery,
                lightningTableName,
                upsertComponents.keyColumns.zip(upsertComponents.keyOldExpressions) { column, value -> "$column = $value" },
                aggregateColumnTypes,
            )

        val triggerGen = TriggerGenerator()
        return mapOf(
            "insert" to
                triggerGen.buildInsertTrigger(
                    lightningTableName, baseTableName,
                    newRowPredicate, newUpsertStatement,
                ),
            "update" to
                triggerGen.buildUpdateTrigger(
                    lightningTableName, baseTableName,
                    oldRowPredicate, oldUpsertStatement,
                    newRowPredicate, newUpsertStatement,
                    cleanupStatement,
                ),
            "delete" to
                triggerGen.buildDeleteTrigger(
                    lightningTableName, baseTableName,
                    oldRowPredicate, oldUpsertStatement,
                    cleanupStatement,
                ),
        )
    }

    /**
     * Removes a group once its last row is gone.
     *
     * While a backfill runs, a row count of 0 can also mean that a deleted row is still to be added.
     * Its amount is then still missing from the totals, and removing the group would lose that.
     * So the totals must be 0 as well or, for inexact types that may not return to 0, the group must
     * have no rows left in the base table.
     */
    private fun buildCleanupStatement(
        parsedQuery: ParsedQuery,
        lightningTableName: String,
        keyConditions: List<String>,
        aggregateColumnTypes: Map<String, String>,
    ): String {
        val aggregates = parsedQuery.aggregates
        val hasExactTotals =
            aggregates.filter { it.func == "SUM" }.all { EXACT_TYPE.containsMatchIn(aggregateColumnTypes[it.col].orEmpty()) }

        val isEmpty =
            if (hasExactTotals) {
                aggregates.map { "`${it.alias}` = 0" }
            } else {
                val rows = keyConditions + listOfNotNull(parsedQuery.whereClause?.let { "($it)" })
                listOf(
                    "`${aggregates.rowCountColumn}` = 0",
                    "NOT EXISTS (SELECT 1 FROM `${parsedQuery.baseTableName}` WHERE ${rows.joinToString(" AND ")})",
                )
            }
        return "DELETE FROM `$lightningTableName` WHERE ${(keyConditions + isEmpty).joinToString(" AND ")};"
    }

    private fun formatPreview(
        tableDdl: String,
        triggers: Map<String, String>,
    ): String {
        return """-- Lightning table to create:
$tableDdl

-- Triggers to create:
${triggers["insert"]}

${triggers["update"]}

${triggers["delete"]}"""
    }

    private fun trimIdentifier(identifier: String): String {
        var result = identifier.trim().trim('`', '"')
        if (result.contains('.')) {
            result = result.split('.').last().trim('`', '"')
        }
        return result
    }

    private fun convertToSnakeCase(text: String): String {
        return text.replace(Regex("([a-z])([A-Z])"), "$1_$2")
            .lowercase()
            .replace(Regex("[^a-z0-9_]"), "_")
    }

    private fun sanitizeIdentifier(identifier: String): String {
        return identifier.replace(Regex("[^a-zA-Z0-9_]"), "_")
    }

    private companion object {
        val EXACT_TYPE = Regex("^(tinyint|smallint|mediumint|int|bigint|decimal)\\b", RegexOption.IGNORE_CASE)
    }
}
