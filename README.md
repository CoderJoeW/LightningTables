> **⛔ DO NOT USE IN PRODUCTION**
> LightningTables is an early alpha. It adds triggers to your tables, and its [known limitations](#-known-limitations) can make your application's own writes fail or leave a summary with wrong totals. Only use it on data you can afford to lose. Expect breaking changes.

---

[![Tests](https://github.com/CoderJoeW/LightningTables/actions/workflows/tests.yml/badge.svg)](https://github.com/CoderJoeW/LightningTables/actions/workflows/tests.yml)
[![Code Quality](https://github.com/CoderJoeW/LightningTables/actions/workflows/code-quality.yml/badge.svg)](https://github.com/CoderJoeW/LightningTables/actions/workflows/code-quality.yml)
[![Coverage](https://github.com/CoderJoeW/LightningTables/actions/workflows/coverage.yml/badge.svg)](https://github.com/CoderJoeW/LightningTables/actions/workflows/coverage.yml)
![Status: Alpha](https://img.shields.io/badge/status-alpha-orange.svg)

# ⚡ LightningTables (aka the summary slayer)

**Kill hand-written summary tables.**

LightningTables is an experimental **materialized view engine for MariaDB**. It turns a single aggregate query into a summary table that is updated on every write.

You provide the query.
LightningTables creates the summary table, generates the triggers that maintain it, and fills it with your existing data.

![Demo](demo-gif.gif)

---

## 🚀 What LightningTables Does

- Takes a query and **creates a summary table** (a "lightning table") for it
- Generates the **triggers** that keep it updated on INSERT, UPDATE and DELETE
- **Backfills** existing rows in small chunks while your application keeps writing
- Lets you read the result with a plain `SELECT` instead of aggregating every time

```sql
-- Your query
SELECT user_id, SUM(cost) AS total_cost
FROM transactions
WHERE type = 'DEBIT'
GROUP BY user_id

-- What you read instead
SELECT user_id, total_cost FROM my_lightning_table
```

---

## 🏁 Getting Started

You need a JDK (the project is built and tested with 25), Maven, and a MariaDB database for testing.

```bash
# Build the engine, then the command line tool
(cd LightningTables-core && mvn install -DskipTests)
(cd LightningTables-cli && mvn package)

java -jar LightningTables-cli/target/LightningTables-cli-v0.0.2-alpha.jar
```

The tool asks for your database connection and can then create, list and delete lightning tables. A lightning table needs a name that no other table has. Answer `y` when it offers to create its application tables: creating a lightning table does not work without them.

| Module | Contents |
|---|---|
| `LightningTables-core` | The engine: query parsing, trigger generation, backfill |
| `LightningTables-cli` | The interactive command line tool |
| `LightningTables-demo` | A live benchmark of a query against its lightning table |

---

## ⚙️ Requirements

- **MariaDB 10.7 or newer.** Tested on 10.11, 11.4 and 13.1.
- **InnoDB** tables, and `binlog_format` set to `ROW` or `MIXED` (the default) if binary logging is on.
- If binary logging is on, the database user needs the `SUPER` privilege to create triggers, or the server needs `log_bin_trust_function_creators=ON`.
- The base table needs a **single-column primary key**: an integer, or a UUID stored as `UUID`, `CHAR`, `VARCHAR`, `BINARY` or `VARBINARY`.

An `updated_at` column is **not** needed.

---

## 🔎 Supported Queries

A query can use:

- `SUM(column)` and `COUNT(*)`, at least one of them
- One table
- `WHERE`, using only values from the row itself
- `GROUP BY` on plain columns

Everything else is refused with an error, because a lightning table could not keep it correct. That includes:

- `AVG`, `MIN`, `MAX`, `COUNT(column)` and `DISTINCT`. For an average, use `SUM` and `COUNT(*)` and divide when reading.
- `JOIN`, subqueries, `HAVING`, `ORDER BY`, `LIMIT` and `WITH ROLLUP`. Sort, filter and limit when you read the lightning table.
- Conditions that change without the row changing, such as `NOW()`, `CURRENT_DATE`, `RAND()` or `@variables`

A lightning table names its group columns after the base table's columns, so an alias such as `user_id AS uid` is ignored. Aliases on `SUM` and `COUNT` are used.

---

## 🧠 How It Works

### 🔒 Step 1: Create the triggers

The base table is locked for writing while LightningTables creates the triggers and notes the highest primary key. Before that, MariaDB waits for running transactions on the table to finish, so **a long transaction delays the lock, and your writes with it**. The time needed does not depend on the size of the table.

Two kinds of triggers are created:

- **Permanent triggers** apply every change to the lightning table.
- **Temporary triggers** remember what a row looked like before its first change during the backfill. They store this in a table called `<lightning table>_backfill`.

### 🔄 Step 2: Backfill the existing rows

Existing rows are added in primary key order, 5,000 at a time, by four threads. Each chunk is one short statement that does not lock the rows it reads. There is no long-running transaction or snapshot, so this also works for very large tables.

Your application can insert, update and delete rows in the meantime. A chunk takes unchanged rows from the base table and the original values of changed rows from the temporary table. The permanent triggers account for the change itself, so **every row is counted exactly once**.

Until the backfill has finished, the lightning table contains **incomplete totals**.

### 🧹 Step 3: Clean up

The temporary triggers and their table are removed. From here on, the permanent triggers do all the work.

If the backfill fails, its triggers are removed, but the incomplete lightning table stays. If the process is killed, the triggers stay too. In both cases, delete the lightning table with the command line tool and create it again.

    Time ─────────────────────────────────────────────────────────▶

    [ Lock ]  create triggers, note the highest key
        |
    [ Unlock ]
        |
        |   Application writes ──▶ permanent triggers ──▶ lightning table
        |                     └──▶ temporary triggers ──▶ original values
        |                                                      |
        |   Existing rows, chunk by chunk ─────────────────────┴──▶ lightning table
        |
    [ Done ]  remove the temporary triggers and table

---

## 🚧 Known Limitations

**These can make your application's own writes fail**, because the triggers run inside them:

- A `SUM` column has the same type as the column it adds up. When the total no longer fits, writes to the base table fail.
- Summing an `UNSIGNED` column makes updates and deletes fail.
- A `NULL` in a summed column or a `GROUP BY` column makes the write fail. Only use `NOT NULL` columns.
- On MariaDB 11.6 and newer, a transaction that reads first and writes later can fail with error 1020, "Record has changed since last read". This happens when another transaction changed the same group in between. Retry the transaction, or set `innodb_snapshot_isolation=OFF`.
- With MariaDB 13.1 and version 3.5.7 of the MariaDB JDBC driver, a batch insert into the base table throws an `ArrayIndexOutOfBoundsException`, although the rows and totals were written. Adding `useBulkStmtsForInserts=false` to your application's connection URL avoids it.

**These leave wrong totals without an error**, because MariaDB runs no triggers for them:

- `TRUNCATE TABLE` on the base table
- Rows changed by a foreign key, such as `ON DELETE CASCADE`

**There is no tool to check or rebuild a lightning table.** Delete it and create it again.

**It costs write performance.** Every write also updates a row in the lightning table and holds a lock on it until the transaction ends. Transactions that change the same group therefore wait for each other, and can deadlock. A query without `GROUP BY` has only one group, so all writes to that table are done one at a time.

---

## ❓ FAQ

### Is this safe for production use?
**No.** See the known limitations above.

### Why triggers and not cron jobs?
A cron job recalculates the summary on a schedule: the data is stale between runs, and every run gets slower as the table grows. Triggers apply only what changed, in the same transaction as the write. The price is that every write does more work.

### What happens if the database crashes?
A write and its summary update are in the same transaction, so either both are saved or neither is. If a backfill was running, delete the lightning table and create it again.

### Does this replace MariaDB's built-in views?
No. A view can contain any query and is calculated when you read it. A lightning table supports only simple aggregates, but its results are already calculated.

---

## 🎯 What It Is Aimed At

Data that is read far more often than it is written, such as:

- Dashboards and analytics
- Counters and statistics
- Leaderboards

---

## 📜 Philosophy

> *If data changes, derived data should update immediately.*

---

## ⚖️ License

[GNU General Public License v3.0](LICENSE)
