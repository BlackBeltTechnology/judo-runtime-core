# hu.blackbelt.judo.runtime.core.component

Runs components of an application without OSGi. OSGi annotations are input of the build only. See JNG-6510.

| File | Purpose |
|---|---|
| `ApplicationComponent.java` | Base of generated `<Class>_Component`: name, properties, provided and used services, `create`/`connect`/`activate`/`deactivate`. `set(...)` only for private fields. See change: JNG-6510. |
| `ApplicationModule.java` | Guice module of whole application. Reads manifest header `Judo-Guice-Modules`. `start`: check missing services, connect all, activate in order of use. `stop`: reverse. Filter of reference: attributes of model → only check; others → select exactly one component by its properties (JNG-6577). `getAll(type)` for types with several providers. `register(type, instance)`: service that component registers itself and declares with `@Capability`; users get proxy before that, declared but not registered is error (JNG-6577). Jar with `Service-Component` but without header is error. See change: JNG-6510. |
| `ComponentModule.java` | Base of generated module of one jar. See change: JNG-6510. |
| `PropertyType.java` | Annotation type as parameter of `@Activate`: names and conversions as Felix SCR. See change: JNG-6510. |
