# hu.blackbelt.judo.runtime.core.component.processor

| File | Purpose |
|---|---|
| `ComponentProcessor.java` | Annotation processor, option `-Ajudo.component.module=<class>`. One `<Class>_Component` per `@Component`, one `ComponentModule` per jar. What needs Karaf is compile error at its element. Follows rules of Karaf that descriptor does not show: `activate`/`deactivate` without annotation count, also of base class; references by name order; defaults of property types in order activate, modified, deactivate. policy, policyOption, unbind and `@Modified` method have no influence. `@Capability(osgi.service, objectClass=X)` → `registers(X.class)`, unknown name ignored. See change: JNG-6510, JNG-6577. |
