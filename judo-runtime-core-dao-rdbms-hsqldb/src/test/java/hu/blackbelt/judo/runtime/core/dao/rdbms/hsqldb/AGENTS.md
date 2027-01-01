# AGENTS.md — `judo-runtime-core-dao-rdbms-hsqldb/src/test/java/hu/blackbelt/judo/runtime/core/dao/rdbms/hsqldb`

Tests of the HSQLDB time zone SQL functions used by the RDBMS DAO.

| File | Purpose |
| --- | --- |
| `HsqldbTimeZoneFunctionsTest.java` | Tests the UTC-to-local and local-to-UTC functions of `HsqldbTimeZoneFunctions`, installed per zone on an in-memory HSQLDB. Covers Budapest DST gaps and overlaps, repeated `install`, and null input. `everyZoneIsTheSameAsInJava` compares every available zone with `java.time` around each transition and fails on any mismatch; the message lists only the first 10 failures and the total count. |
