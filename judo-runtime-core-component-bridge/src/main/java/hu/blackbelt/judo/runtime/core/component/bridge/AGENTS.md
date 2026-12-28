# AGENTS.md — `judo-runtime-core-component-bridge/src/main/java/hu/blackbelt/judo/runtime/core/component/bridge`

Runs Declarative Services components without OSGi, from descriptors that Karaf uses. Public: `ComponentBridge`, `ServiceRegistry`. See JNG-6054.

| File | Purpose |
| --- | --- |
| `Component.java` | One component. Constructor resolves class, methods, fields: errors before first component runs. `start(id)`: create, set references, `activate`, publish. `stop()`: unregister, `deactivate`, `unbind`, remove services it registered itself. Dynamic references follow registry (`serviceAdded`, `serviceRemoved`); `outdatedReferences()` = static greedy ones Karaf would set again. |
| `ComponentBridge.java` | `scan(loader, manifests)` reads `Service-Component` headers, reports every component that cannot run in one exception. `start()`: component starts after all open components that can provide its services (interface, target filter); cycle → one with only dynamic waits first. Missing mandatory service or failing component → exception, started ones stopped. Error lists causes only. `stop()` reverse order. |
| `ComponentDescriptor.java` | Reads descriptor XML, namespaces scr v1.0–v1.4. Every element and attribute is supported, listed in `NO_INFLUENCE`, or error. Never ignore silently. Property `<reference>.target` overrides target. |
| `OsgiApi.java` | Proxies for `ComponentContext`, `BundleContext`, `ServiceRegistration`, `ServiceReference`. Unsupported method → `UnsupportedOperationException` with method and component. Second `unregister` → `IllegalStateException` as in OSGi. |
| `ServiceRegistry.java` | Services by interface, properties not case-sensitive, LDAP filters by `FrameworkUtil`. `find`: highest `service.ranking`, then first registered. Listener also gets services registered before it. Thread-safe. |
