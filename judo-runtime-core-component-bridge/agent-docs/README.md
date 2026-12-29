# JUDO Runtime Core :: Component Bridge

Runs the Declarative Services components of an application without OSGi. It reads the descriptors (`OSGI-INF/*.xml`) that Karaf uses too, so the same jar runs on both.

## Usage

```java
ServiceRegistry services = new ServiceRegistry();
services.register(DAO.class, dao, Map.of("judo.model.name", "shop", "type", "composite"));   // services of the platform
services.addListener(listener);                                                              // gets what the components publish

ComponentBridge bridge = new ComponentBridge(services, configurations);                      // properties by name, on Karaf etc/<name>.cfg
bridge.scan(classLoader, manifest -> manifest.toString().contains("shop-application-"));     // jars of the application
bridge.start();
...
bridge.stop();
```

Register the services of the platform with the properties that they have on Karaf: the references of the components filter by them.

## Supported

- References by field or by `bind` / `unbind` method, `0..1` and `1..1`, target filter, `static` and `dynamic`, `service.ranking`.
- `activate` and `deactivate` with `ComponentContext`, `BundleContext`, `Map` and component property type (`Config config`) parameters.
- Configuration by `configuration-pid`, or by the name of the component if it does not declare one. It overrides the properties of the descriptor and, with `<reference>.target`, the filter of a reference. A component that requires a configuration and has none does not start, as on Karaf.
- Component properties, published services.
- `BundleContext.registerService`, `ServiceRegistration.unregister`, `ServiceRegistration.getReference`, `ServiceReference.getProperty`, `ServiceReference.getPropertyKeys`.

Everything else is an error that names the descriptor or the method: nothing is ignored. `bridge.start(properties -> ...)` selects components that may stay out if a service is missing. Generated components of operations need this: they exist for script operations too, which have no Java implementation. Check afterwards with `DispatcherFunctionRegistry` that every operation has a function.

Not supported now: component property types with `value()` or `PREFIX_`, several configurations of one component, factory configurations, `0..n` and `1..n`, constructor injection, component factories, service scopes.

## Different from Karaf

| | Karaf | Bridge |
|---|---|---|
| Missing mandatory service | The component waits without a message | The start fails and lists the causes |
| A component fails to start | The others run | The start fails, the others are stopped |
| Configuration changes at runtime | `modified` is called, or the component starts again | Configurations are read once; `modified` is never called |
| Component without `immediate="true"` | Starts when its service is used | Starts with the others |
| Service appears after a component with a static greedy reference to it | The component starts again | Avoided by the order of the start; in a cycle the start fails |
