# AGENTS.md — `CrossOriginResourceSharingFilterProvider.java`

Guice `Provider<CrossOriginResourceSharingFilter>` mapping CORS settings onto the Apache CXF CORS
filter.

Exports:

- `<CrossOriginResourceSharingFilter> get()`
- eight optional `@Inject @CxfConfigurations.CxfCors*` fields with defaults: `corsAllowOrigin`
  (`*`), `corsAllowCredentials` (`true`), `corsAllowHeaders`
  (`Content-Type,Origin,Accept,Authorization,X-Judo-SignedIdentifier,X-Judo-CountRecords,X-Judo-Mask,X-Judo-RequestParameters,X-Judo-MarkSelectedRangeItems`),
  `corsExposeHeaders` (`Content-Disposition,X-Exchange-Id,X-Fault,X-Judo-Count`), `corsMaxAge` (`-1`),
  `corsPrefligthErrorStatus` (`400`), `corsBlockIfUnauthorized` (`false`),
  `corsDefaultOptionsMethodsHandlePreflight` (`false`)

Contracts:

- `get()` configures one `CrossOriginResourceSharingFilter` via
  `setAllowOrigins`/`setAllowCredentials`/`setAllowHeaders`/`setExposeHeaders`/`setMaxAge`/
  `setBlockCorsIfUnauthorized`/`setDefaultOptionsMethodsHandlePreflight`/`setPreflightErrorStatus`
  and returns it (JNG-6487).
- `corsAllowOrigin` `*` leaves the origin list empty: CXF then allows every origin and echoes it. A literal `*` would
  allow none.
