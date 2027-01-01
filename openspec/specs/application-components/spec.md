# application-components Specification

## Purpose

Runs the components of an application (OSGi annotations `@Component`, `@Reference`, `@Activate`, `@Deactivate`) without OSGi. Module `judo-runtime-core-component`. See JNG-6510.

## Requirements

### Requirement: Generated at build time
The annotation processor SHALL generate one Java class for each component and one Guice module for the jar. The application code SHALL NOT change, and the same jar SHALL run on Karaf.

#### Scenario: Component that needs Karaf
- **WHEN** a component uses a feature that only works on Karaf, for example a factory or a list of services
- **THEN** the compiler SHALL report an error at this element

### Requirement: Static start
All components SHALL be created before the injector exists, then connected, then activated, each one after the components that it uses. Services SHALL NOT appear or disappear later.

#### Scenario: Components need each other
- **WHEN** two components have a reference to each other
- **THEN** both SHALL get the reference before the first of them is activated

#### Scenario: Missing service
- **WHEN** mandatory references have no service
- **THEN** the start SHALL fail before any activation and name every component and service

#### Scenario: Several providers
- **WHEN** a component refers to a type that several components provide
- **THEN** the start SHALL fail and name the providers

#### Scenario: Filter on the properties of a component
- **GIVEN** two components that provide the same type, one with the property `profile=real`
- **WHEN** a reference has the target `(profile=real)`
- **THEN** it SHALL get that component, and the start SHALL fail if the filter does not select exactly one

#### Scenario: Activation fails
- **WHEN** a component fails to activate
- **THEN** the components that are active SHALL be deactivated in reverse order

### Requirement: Services registered by a component
A component MAY register a service when it is activated, if it declares the interface with `@Capability`. The components that use the interface SHALL be activated after it.

#### Scenario: Messages of the application
- **GIVEN** a component that declares `ShopMessages` and registers it with `I18nService` in `@Activate`
- **WHEN** another component has a reference to `ShopMessages`
- **THEN** the application starts and the reference gives the registered messages

#### Scenario: Declared, but not registered
- **WHEN** the component does not register the interface and another one uses it
- **THEN** the start SHALL fail and name the component and the interface

### Requirement: Configuration
A component SHALL get the configuration with its pid. One that requires a configuration and has none SHALL NOT start.

#### Scenario: Needed component without configuration
- **WHEN** another component needs a service of a component without its required configuration
- **THEN** the error SHALL name the missing configuration

### Requirement: Jars built for Karaf only
A jar of the application with components but without the header `Judo-Guice-Modules` SHALL be an error.

#### Scenario: Old jar
- **WHEN** the application contains a jar that was not built with the annotation processor
- **THEN** the start SHALL fail and name the jar
