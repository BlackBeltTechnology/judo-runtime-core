# AGENTS.md — `judo-runtime-core-component/src/test/java/hu/blackbelt/judo/runtime/core/component`

Tests of the component processor: test sources are compiled in-process and started with Guice, without OSGi.

| File | Purpose |
| --- | --- |
| `ComponentProcessorTest.java` | Compiles test sources with `ComponentProcessor` and starts them with `ApplicationModule` and Guice. Covers start/stop order, references, `@Capability`, property filters and Karaf-only compile errors. Static `registration` is never reset; only `EVENTS` is cleared per test. `declaredServiceWithoutInfluence` ends with an unasserted `register` call. |
