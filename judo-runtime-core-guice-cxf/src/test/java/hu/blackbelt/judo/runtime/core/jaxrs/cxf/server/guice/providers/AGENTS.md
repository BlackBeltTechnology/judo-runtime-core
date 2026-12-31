# AGENTS.md — `judo-runtime-core-guice-cxf/src/test/java/hu/blackbelt/judo/runtime/core/jaxrs/cxf/server/guice/providers`

| File | Purpose |
| --- | --- |
| `HeaderMaskingEventSenderTest.java` | JUnit 5. Maps CXF message with `DefaultLogEventMapper`, checks values of sensitive headers are `***` with exact, lower and upper case names; other headers and request itself unchanged. See change: JNG-6566. |
