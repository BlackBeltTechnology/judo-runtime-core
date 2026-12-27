# AGENTS.md — `judo-runtime-core-dao-rdbms-postgresql/src/main/resources/liquibase`

Liquibase change log for the PostgreSQL adapter: bootstraps null-aware `uuid` min/max aggregates and the root changelog that includes them.

| File | Purpose |
| --- | --- |
| `create-min-max.sql` | Liquibase formatted SQL installing null-aware `uuid` min/max aggregates. Creates plpgsql `min_uuid`/`max_uuid(uuid, uuid)` (both NULL→NULL, one NULL→the other, else smaller/larger) then aggregates `min(uuid)`/`max(uuid)` using them as `sfunc`/`combinefunc`, `parallel = safe`, `sortop = operator (<)`/`(>)`. Byte-identical to copy in `judo-services-persistence-postgresql`, header included: Liquibase stores checksum, difference blocks start on database of other runtime. `PostgresqlRdbmsInitTest` pins checksum. See JNG-6487. |
| `postgresql-init-changelog.xml` | Liquibase `databaseChangeLog` root (dbchangelog-3.4.xsd) that `<include file="create-min-max.sql" relativeToChangelogFile="true" />`. First drops leftover `min_uuid`/`max_uuid` of dropped database, only when `create-min-max.sql` has not run yet. See JNG-6487. |