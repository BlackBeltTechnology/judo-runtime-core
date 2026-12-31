## MODIFIED Requirements

### Requirement: Precision and scale validation
The `PrecisionValidator` SHALL reject numeric values whose precision or scale exceeds the defined constraints. The result SHALL NOT depend on the default locale of the JVM.

#### Scenario: Integer exceeding precision
- **GIVEN** an `EAttribute` with `precision=5` and a `BigInteger` value of `123456` (precision 6)
- **WHEN** `validateValue(instance, feature, value, context)` is called
- **THEN** a collection containing a `ValidationResult` with code `ERROR_PRECISION_VALIDATION_FAILED` is returned

#### Scenario: Decimal exceeding scale
- **GIVEN** an `EAttribute` with `precision=10` and `scale=2` and a `BigDecimal` value of `1.234` (scale 3)
- **WHEN** `validateValue(instance, feature, value, context)` is called
- **THEN** a collection containing a `ValidationResult` with code `ERROR_SCALE_VALIDATION_FAILED` is returned

#### Scenario: Non-numeric value for precision
- **GIVEN** an `EAttribute` with a `precision` constraint and a non-Number value
- **WHEN** `validateValue(instance, feature, value, context)` is called
- **THEN** an `IllegalStateException` is thrown with message "Precision/scale constraints are supported on Number types only"

#### Scenario: Float value with a decimal-comma locale
- **GIVEN** an `EAttribute` with `precision=6` and `scale=2`, a `Float` value of `1234.56` and the default locale `hu_HU`
- **WHEN** `validateValue(instance, feature, value, context)` is called
- **THEN** an empty collection is returned and no exception is thrown
