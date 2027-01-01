# AGENTS.md — `judo-runtime-core/src/test/java/hu/blackbelt/judo/runtime/core/utils`

Tests of `RuntimeVariableResolver`, the settings lookup over environment variables, system properties and a properties file.

| File | Purpose |
| --- | --- |
| `RuntimeVariableResolverTest.java` | JUnit tests of `RuntimeVariableResolver`. Environment names are `JUDO_PLATFORM_` plus the upper snake form of the key. Precedence: system property over environment over properties file. Empty values count as set. Bad numbers and booleans throw `IllegalArgumentException` naming the variable. A missing file throws `UncheckedIOException`. |
