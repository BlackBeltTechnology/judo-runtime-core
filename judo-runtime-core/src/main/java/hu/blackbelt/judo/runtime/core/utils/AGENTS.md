# AGENTS.md — `judo-runtime-core/src/main/java/hu/blackbelt/judo/runtime/core/utils`

Helpers without framework dependencies.

| File | Purpose |
| --- | --- |
| `RuntimeVariableResolver.java` | Platform settings by Karaf names (`rdbmsDbHost`). Order: properties file < environment `JUDO_PLATFORM_RDBMS_DB_HOST` < system property. File and system properties also accept `judo.platform.rdbms.db.host`, which wins over short name. `getVariableAsString/Boolean/Integer/Long(name, default)`. Empty text is value, not default (as on Karaf). Unparsable number/boolean, missing file → exception naming variable and source. Name rule must match `osgi-configuration-mapper` `TemplateProcessor.replacePrefixedKeys`. No Guice module reads it by itself. See JNG-6064. |
