# judo-runtime-core-component

Runs the components of an application without OSGi. The OSGi annotations are only input of the build.

## Build of the application

Add this module with scope `provided`. The annotation processor is found on the class path. In each jar with components:

- compiler argument `-Ajudo.component.module=<package>.<Name>Module`: the Guice module to generate
- manifest header `Judo-Guice-Modules: <package>.<Name>Module`
- `Import-Package` without `com.google.inject.*` and `hu.blackbelt.judo.runtime.core.component.*`, so that the same jar runs on Karaf

What needs Karaf is a compile error: factories, references to several services, `BundleContext`, `ServiceReference`.

## Runtime

```java
ApplicationModule application = new ApplicationModule(modelName, configurations).scan(loader, jarsOfTheApplication);
Injector injector = Guice.createInjector(application, platformModules);
application.start(injector);   // reports all missing services, connects all components, then activates them
application.getAll(OperationCallInterceptor.class);   // services with several providers
application.stop();
```
