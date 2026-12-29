# AGENTS.md — `judo-runtime-core-component-bridge/src/test/java/hu/blackbelt/judo/runtime/core/component/bridge`

| File | Purpose |
| --- | --- |
| `ComponentBridgeTest.java` | Writes descriptors to temp directory, runs real test components: order, filters, ranking, missing services, failure, cycles (dynamic, static), services at runtime, services registered in `activate`, unsupported features and OSGi calls, configurations (name, override, required, typed). See JNG-6054. |
