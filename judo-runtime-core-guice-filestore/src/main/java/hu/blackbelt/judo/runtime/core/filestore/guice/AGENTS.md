# AGENTS.md — `judo-runtime-core-guice-filestore/src/main/java/hu/blackbelt/judo/runtime/core/filestore/guice`

Guice wiring of `osgi-filestore` without OSGi. Same table, change set, tokens and paths as Karaf, so an application can switch in both directions.

| File | Purpose |
| --- | --- |
| `FileStoreServlets.java` | Mounts `/<name>/upload` and `/<name>/download` on `JettyContainer`. Token always required. `jakarta.servlet`, Jetty EE 10 `ServletHolder`. See JNG-6520, JNG-6548. |
| `FileStoreTable.java` | Runs `liquibase/changelog.xml` of `filestore-rdbms` before first use. Loads it only from that jar: name can exist in other jars. Change log name must stay that of Karaf. See JNG-6520. |
| `FileStoreType.java` | `FILESYSTEM`, `RDBMS`, `S3`. See JNG-6520. |
| `JudoFileStoreModule.java` | Guice `AbstractModule`. Binds `FileStoreService` by type, `TokenIssuer`, `TokenValidator`, `KeyProvider`, `MimeTypeService`. No type: only tokens, as Karaf. Defaults in nested `JudoFileStoreModuleConfiguration`. See JNG-6520. |
| `MimeTypes.java` | `MimeTypeService` with the type lists of the Sling bundle. Service of the bundle needs OSGi classes. First mapping wins, as there. See JNG-6520. |
