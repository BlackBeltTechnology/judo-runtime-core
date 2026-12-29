# Component Bridge Specification

## Purpose
Runs the Declarative Services components of an application without OSGi, from the descriptors in its jars, so that the same jar runs on Karaf and in a standalone application.

## Architecture
- **ServiceRegistry** (`hu.blackbelt.judo.runtime.core.component.bridge.ServiceRegistry`): services of the platform and of the components, by interface and properties. Listeners get every service.
- **ComponentBridge** (`hu.blackbelt.judo.runtime.core.component.bridge.ComponentBridge`): reads the descriptors, starts and stops the components.

## Requirements

### Requirement: Descriptors
The bridge SHALL read the descriptors that the `Service-Component` header of the selected jars names. It SHALL reject every feature that it does not support or know, and SHALL report all affected components in one error before a component starts.

#### Scenario: Unsupported feature
- **GIVEN** two components, one with a component factory and one with `cardinality="0..n"`
- **WHEN** the jar is scanned
- **THEN** an exception SHALL name both descriptors and features, and no component SHALL start

### Requirement: Configuration
The bridge SHALL apply configurations by the `configuration-pid` of the component, or by its name if it does not declare one. The configuration SHALL override the properties of the descriptor.

#### Scenario: Required configuration is missing
- **GIVEN** a component with `configuration-policy="require"` and no configuration for it
- **WHEN** the bridge starts
- **THEN** the component SHALL NOT start, the other components SHALL start, and the log SHALL name the component and the configuration

#### Scenario: Service of a component without configuration is needed
- **GIVEN** the same component, and another one with a mandatory reference to its service
- **WHEN** the bridge starts
- **THEN** the start SHALL fail, and the message SHALL name the missing service and the missing configuration

#### Scenario: Typed configuration
- **GIVEN** an activation method with a component property type and a configuration with texts
- **WHEN** the component starts
- **THEN** the values SHALL be converted to the types of the component property type; a text that cannot be converted SHALL be an error that names the property

### Requirement: Order of the start
A component SHALL start after the components that can provide a service for one of its references. Components SHALL stop in the reverse order.

#### Scenario: Better service of another component
- **GIVEN** a service of the platform, and a component that publishes the same interface with a higher `service.ranking`
- **WHEN** a component with a reference to the interface starts
- **THEN** it SHALL get the service with the higher ranking

#### Scenario: Cycle with a dynamic reference
- **GIVEN** two components that refer to each other, one of them with an optional dynamic reference
- **WHEN** the bridge starts
- **THEN** the component with the dynamic reference SHALL start first and SHALL get the service of the other one afterwards

#### Scenario: Cycle with static references
- **GIVEN** two components that refer to each other, one of them with an optional static greedy reference
- **WHEN** the bridge starts
- **THEN** the start SHALL fail and name the component and the reference

### Requirement: Failure of the start
If a component fails or a mandatory reference cannot be resolved, the start SHALL fail and the components that already run SHALL be stopped.

#### Scenario: Missing service
- **GIVEN** a component without its mandatory service, and a second one that needs the first one
- **WHEN** the bridge starts
- **THEN** the message SHALL name the first component with interface and filter, and SHALL NOT list the second one as a cause

### Requirement: Optional components
The caller SHALL be able to select components by the properties of their descriptor that stay out if a service they need is missing. All other components SHALL still be required.

#### Scenario: Component of an operation that has a script
- **GIVEN** a generated component with the property `operation.name` that needs a Java implementation, and no such implementation
- **WHEN** the bridge starts and the caller selected the components with `operation.name`
- **THEN** the component SHALL NOT start, and the start SHALL succeed

#### Scenario: Another component needs it
- **GIVEN** a component that is not selected and needs a service of a component that stayed out
- **WHEN** the bridge starts
- **THEN** the start SHALL fail and name the missing service

### Requirement: Services of components
Services that a component publishes by its descriptor or registers in its activation SHALL be available to the other components and to the listeners, with their properties, until the component stops.

#### Scenario: Function of an operation
- **WHEN** a component registers a `java.util.function.Function` with an `operation.name` in its activation
- **THEN** the listeners SHALL get the service with this property, and its removal when the component stops

### Requirement: OSGi API
Calls of OSGi methods that the bridge does not support SHALL fail with the name of the method and of the component.

#### Scenario: Lookup in the bundle context
- **WHEN** a component calls `BundleContext.getServiceReference`
- **THEN** the call SHALL throw `UnsupportedOperationException` that names the method and the component
