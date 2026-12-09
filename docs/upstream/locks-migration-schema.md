# Restrict the locks primary key upgrade to AX's own table

Related: google/ax#617, which added the upgrade. The same SQL is still on google/ax `main`.

## Problem

`internal/store/postgres/schema.sql` upgrades a pre-release `locks` table from `PRIMARY KEY (key)` to `PRIMARY KEY (key, token)`. It decides whether to run by looking for a single-column primary key on any table named `locks`:

```sql
FROM pg_index i
JOIN pg_class c ON c.oid = i.indrelid
WHERE c.relname = 'locks' AND i.indisprimary AND i.indnatts = 1
```

`pg_class.relname` is not schema-qualified, so a `locks` table with a single-column key in any other schema of the same database matches. The `ALTER TABLE locks` statements that follow resolve through `search_path` to AX's own table, so every ax-server start drops and re-adds AX's primary key. While it is gone, replicas taking locks have no uniqueness guarantee, and the start does needless DDL under the schema advisory lock.

## Change

Find the table the same way the `ALTER TABLE` does:

```sql
FROM pg_index i
WHERE i.indrelid = 'locks'::regclass AND i.indisprimary AND i.indnatts = 1
```

`'locks'::regclass` resolves through `search_path`, and the `CREATE TABLE IF NOT EXISTS locks` just above guarantees it exists.

## Tests

`internal/store/postgres/store_test.go` `TestSchemaUpgradeIgnoresLocksInOtherSchemas` (runs with `AX_TEST_POSTGRES_URL`) creates `ax_test_other.locks` with a single-column primary key, runs `createSchema`, and checks that AX's `locks` primary key index keeps its OID and two columns and that the other table is untouched. Against the old SQL it fails because the index is recreated with a new OID. The existing `TestSchemaUpgradesLegacySingleColumnLocksPK` still covers the upgrade itself.
