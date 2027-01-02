# AGENTS.md — `judo-runtime-core/src/test/java/hu/blackbelt/judo/runtime/core`

Package tests of the runtime core root package. Only `PlatformTimeZoneTest` lives here.

| File | Purpose |
| --- | --- |
| `PlatformTimeZoneTest.java` | JUnit tests of `PlatformTimeZone.resolve`, `isUtc` and `isUnknownTz`. `resolve` trims input and uses `ZoneId.systemDefault()` for null or blank. An unknown zone throws `IllegalArgumentException` naming it. `isUnknownTz` returns false for `Europe/Budapest` even when the JVM zone is GMT. |
