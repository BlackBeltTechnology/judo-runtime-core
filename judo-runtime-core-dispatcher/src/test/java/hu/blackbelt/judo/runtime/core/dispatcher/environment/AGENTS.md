# AGENTS.md — `judo-runtime-core-dispatcher/src/test/java/hu/blackbelt/judo/runtime/core/dispatcher/environment`

Tests of the system time suppliers (`current_timestamp`, `current_date`, `current_time`) and of the per-request instant.

| File | Purpose |
| --- | --- |
| `CurrentTimestampProviderTest.java` | Tests that `CurrentTimestampProvider` returns UTC wall-clock time whatever the JVM or configured zone (JNG-6429). `setUp` sets the JVM default `TimeZone` to Tokyo; `tearDown` restores it. `truncatesToMilliseconds` expects nanoseconds to be cut, not rounded. |
| `RequestInstantTest.java` | Tests `RequestInstant` open/close: variables read through `resolver` share one instant per request (JNG-6429). A nested `open` returns false and keeps the outer instant. `requestInstantIsNotSharedWithChildThreads` shows a child thread opens its own instant. `nullOfTheSupplierIsKept` expects a `null` supplier result to pass through. |
