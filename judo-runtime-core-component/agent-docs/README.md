# judo-runtime-core-component

Runs the components of an application without OSGi. The OSGi annotations are only input of the build.

## Build of the application

Add this module with scope `provided`. The annotation processor is found on the class path. In each jar with components:

- compiler argument `-Ajudo.component.module=<package>.<Name>Module`: the Guice module to generate
- manifest header `Judo-Guice-Modules: <package>.<Name>Module`
- `Import-Package` without `com.google.inject.*` and `hu.blackbelt.judo.runtime.core.component.*`, so that the same jar runs on Karaf

What needs Karaf is a compile error: factories, references to several services, `BundleContext` as a parameter, `ServiceReference`.

## Runtime

```java
ApplicationModule application = new ApplicationModule(modelName, configurations).scan(loader, jarsOfTheApplication);
Injector injector = Guice.createInjector(application, platformModules);
application.start(injector);   // reports all missing services, connects all components, then activates them
application.getAll(OperationCallInterceptor.class);   // services with several providers
application.stop();
```

## Services that a component registers

Some components register a service when they are activated, for example the messages of the application with `I18nService`. On Karaf the
bundle has to declare this with `@Capability(namespace = "osgi.service", attribute = "objectClass=<interface>")`. Here the processor reads
the same declaration, and the other components get a proxy of the interface. The service of the platform then calls
`application.register(type, instance)`. The component starts before those that use the interface. If it does not register what it declares, the start fails.

A component can also register the service itself: `componentContext.getBundleContext().registerService(...)`. This is the only method of `BundleContext`
that works without Karaf. The type can be a class too. If the component registers in another thread, for example after a retry, the start waits for it, at most one minute.
