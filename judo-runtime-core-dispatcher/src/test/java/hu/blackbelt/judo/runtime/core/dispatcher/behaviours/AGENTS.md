# AGENTS.md — `judo-runtime-core-dispatcher/src/test/java/hu/blackbelt/judo/runtime/core/dispatcher/behaviours`

Unit tests of dispatcher behaviours for export calls.

| File | Purpose |
| --- | --- |
| `ExportCallTest.java` | Unit tests of `ExportCall.exportedAttributes` and `ExportCall.asList` (JNG-6549). With a mask, the mask's order is kept. Without a mask, the attribute named by the `default` annotation of `state` (`_state_default_shop_Order`) is left out. `asList(null)` gives an empty list. |
