# hu.blackbelt.judo.runtime.core.component

Runs components of an application without OSGi. OSGi annotations are input of the build only. See JNG-6510.

| File | Purpose |
|---|---|
| `ApplicationComponent.java` | Base of generated `<Class>_Component`: name, properties, provided and used services, `create`/`connect`/`activate`/`deactivate`. `set(...)` only for private fields. |
| `ApplicationModule.java` | Guice module of whole application. Reads manifest header `Judo-Guice-Modules`. `start`: check missing services, connect all, activate in order of use. `stop`: reverse. `getAll(type)` for types with several providers. Jar with `Service-Component` but without header is error. |
| `ComponentModule.java` | Base of generated module of one jar. |
| `PropertyType.java` | Annotation type as parameter of `@Activate`: names and conversions as Felix SCR. |
| `processor/ComponentProcessor.java` | Annotation processor, option `-Ajudo.component.module=<class>`. What needs Karaf is compile error. policy, policyOption, unbind, `@Modified` have no influence. |
