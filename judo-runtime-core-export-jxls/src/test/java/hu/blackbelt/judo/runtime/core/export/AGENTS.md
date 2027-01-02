# AGENTS.md — `judo-runtime-core-export-jxls/src/test/java/hu/blackbelt/judo/runtime/core/export`

Tests of the JXLS-based Excel export.

| File | Purpose |
| --- | --- |
| `JxlExportUtilTest.java` | Tests `JxlExportUtil.createExcelExportToInputStream` output read back with POI: sampled column counts up to 703 keep their values (703 is AAA; ZZ is 702), only the named attributes appear in the given order, zero records give a title row only, and no exported attributes give no rows. The bytes written to the optional stream equal the returned stream. Sheet name `Order` is fixed in every test. |
