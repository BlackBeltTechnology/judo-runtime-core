## ADDED Requirements

### Requirement: YAML parser of Liquibase
The module SHALL bring SnakeYAML 1.x as a dependency, because Liquibase declares it as optional, but loads its YAML parser on JDK 25 even when only XML changelogs are used.

#### Scenario: Consumer without its own YAML dependency
- **WHEN** a project depends on `judo-runtime-core-dao-rdbms-liquibase` only
- **THEN** `org.yaml:snakeyaml` SHALL be on its runtime classpath
