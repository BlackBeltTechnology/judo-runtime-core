## Tasks for judo-runtime-core

Part of feature: **karaf45-jakarta-runtime**

# judo-runtime-core (rank 8)

Change `karaf45-jakarta-runtime`. Build and test on JDK 21.

- [x] `openspec/changes/archive/2026-12-30-karaf45-jakarta-spike/patches/judo-runtime-core.patch` in the superproject shows the way for the parts that the trial converted; it is not production code. The trial left out all `guice-*` and `spring-*` modules
- [x] CXF 3.6.2 to 4.2.5 (finding F1)
- [x] Add the SnakeYAML dependency that Liquibase needs at runtime on JDK 25 (finding F2). Note: added in `judo-runtime-core-dao-rdbms-liquibase`; not tried on JDK 25, because this module builds on JDK 21
- [x] JNG-6455, `PrecisionValidator`: do not use the locale-dependent `DecimalFormat`. Add a test that runs with a decimal-comma locale such as `hu_HU` and restores the default locale (finding F3). Note: `DecimalFormat` stays, but with the fixed symbols of `Locale.ROOT`, so the rounding does not change
- [x] The Guice modules move to Jakarta too, with CXF 4 and Jetty 12 (EE 10 servlet modules): `guice-cxf`, `guice-jetty` and every other module that uses them, including the file store module of JNG-6520. Do not leave them on `javax` and do not exclude them from the build (finding F4, design D7)
- [x] The same tests run as before: no test removed, disabled or weakened
- [x] Run `python openspec/changes/karaf45-jakarta-runtime/convert-jakarta.py <module>` from the superproject, in a commit of its own (design D2, D3). Note: the script was run first; the commit is left to the orchestrator, agents do not commit
- [x] Fix what is not mechanical: `Import-Package` ranges, SCR descriptors, library versions, changed APIs
- [x] Set `<revision>` in `pom.xml` from 1.0.6 to 2.0.0, keep a `-SNAPSHOT` suffix if there is one (design D5)
- [x] The module build passes, with the command from the agent prompt

