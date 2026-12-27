# `JudoCxfModuleConfiguration.java`

Lombok `@Builder @Getter @Setter` value holder of every CXF/CORS option, with `DEFAULT` = all-defaults instance.
Defaults: server `http://localhost` path `api`, WADL/metrics/logging/log-exception and `exchangeIdInterceptors` true, runtime-exceptions/business-cause false (stack trace must not reach client), CORS origin `*` with credentials true, `corsMaxAge` -1, preflight error status 400.
`cxfDefaultRequestContentType` comes from `SetDefaultContentTypePreMatchContainerRequestFilter.APPLICTION_JSON`.

CORS header lists equal Karaf defaults, include `X-Judo-Mask`, `X-Judo-RequestParameters`, `X-Judo-MarkSelectedRangeItems`. See JNG-6487.
