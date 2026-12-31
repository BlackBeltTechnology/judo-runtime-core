## Context

Part of feature: **karaf45-jakarta-runtime**

## Upstream Changes

## Upstream Module Changes

### cxf-jaxrs-application-manager

**API Surface:**

- `src/main/java/hu/blackbelt/jaxrs/CxfServerManager.java: public void startApplication(final Long applicationId, final Application application, final Bundle registeringBundle, final List<Object> providers)`

- `src/main/java/hu/blackbelt/jaxrs/osgi/BundleDelegatingClassLoader.java: public class BundleDelegatingClassLoader extends ClassLoader`

- `src/main/java/hu/blackbelt/jaxrs/osgi/BundleDelegatingClassLoader.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/BundleDelegatingClassLoader.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/BundleDelegatingClassLoader.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/BundleDelegatingClassLoader.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/BundleDelegatingClassLoader.java: public Bundle getBundle()`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CXFExtensionBundleListener.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CXFExtensionBundleListener.java: public void bundleChanged(BundleEvent event)`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CXFExtensionBundleListener.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CXFExtensionBundleListener.java: public Object load(ClassLoader cl, Bus b)`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CXFExtensionBundleListener.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CXFExtensionBundleListener.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CXFExtensionBundleListener.java: public Extension cloneNoObject()`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CxfOsgiActivator.java: public class CxfOsgiActivator implements BundleActivator`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CxfOsgiActivator.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CxfOsgiActivator.java: public void start(BundleContext context)`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CxfOsgiActivator.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/CxfOsgiActivator.java: public void stop(BundleContext context)`

- `src/main/java/hu/blackbelt/jaxrs/osgi/HttpServiceTrackerCust.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/HttpServiceTrackerCust.java: public void removedService(ServiceReference<HttpService> reference, HttpService service)`

- `src/main/java/hu/blackbelt/jaxrs/osgi/HttpServiceTrackerCust.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/HttpServiceTrackerCust.java: public void modifiedService(ServiceReference<HttpService> reference, HttpService service)`

- `src/main/java/hu/blackbelt/jaxrs/osgi/HttpServiceTrackerCust.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/HttpServiceTrackerCust.java: public HttpService addingService(ServiceReference<HttpService> reference)`

- `src/main/java/hu/blackbelt/jaxrs/osgi/ServletExporter.java: @Override`

- `src/main/java/hu/blackbelt/jaxrs/osgi/ServletExporter.java: public void updated(Dictionary properties) throws ConfigurationException`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: public class CxfServerManagerTest`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: public void setUp() throws Exception`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: @Override`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: public Bus getBus()`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: public void tearDown()`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: public void usesBundleThatRegisteredTheApplication()`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: public void usesBundleOfApplicationClassWhenServiceIsAlreadyUnregistered()`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: public void keepsBundleOnRestart()`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: @Override`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: @Override`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: public Map<String, Object> getProperties()`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: public String get()`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: @Override`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: public Bundle getBundle()`

- `src/test/java/hu/blackbelt/jaxrs/CxfServerManagerTest.java: @Override`


**Files changed:** 27

- `AGENTS.md`

- `CHANGELOG.md`

- `README.md`

- `examples/echo/Echo.java`

- `llms.txt`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/application-management/spec.md`

- `.../specs/cxf-server/spec.md`

- `.../specs/providers/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `pom.xml`

- `.../hu/blackbelt/jaxrs/ApplicationManager.java`

- `.../java/hu/blackbelt/jaxrs/ApplicationStore.java`

- `.../java/hu/blackbelt/jaxrs/CxfServerManager.java`

- `.../java/hu/blackbelt/jaxrs/ServerManager.java`

- `.../hu/blackbelt/jaxrs/SharedProviderStore.java`

- `.../jaxrs/application/BasicApplication.java`

- `.../jaxrs/osgi/BundleDelegatingClassLoader.java`


### karaf-features


**Files changed:** 20

- `AGENTS.md`

- `karaf-features-apache-arrow/pom.xml`

- `.../src/main/feature/feature.xml`

- `karaf-features-common/pom.xml`

- `karaf-features-common/src/main/feature/feature.xml`

- `karaf-features-eclipse-emf/pom.xml`

- `karaf-features-google/pom.xml`

- `karaf-features-google/src/main/feature/feature.xml`

- `karaf-features-jackson/pom.xml`

- `.../src/main/feature/feature.xml`

- `karaf-features-jasperreports/pom.xml`

- `karaf-features-jxls/pom.xml`

- `.../src/main/feature/feature.xml`

- `karaf-features-xdocreport/pom.xml`

- `.../src/main/feature/feature.xml`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `pom.xml`


### mapper


**Files changed:** 10

- `AGENTS.md`

- `README.md`

- `.../blackbelt/mapper/itest/CoercerServiceTest.java`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../karaf45-jakarta-runtime/specs/features/spec.md`

- `.../specs/mapper-itest/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `pom.xml`


### openapi-generator-cxf-jaxrs-client-osgi-ds

**API Surface:**

- `src/test/java/hu/blackbelt/openapi/JakartaOutputTest.java: public class JakartaOutputTest`

- `src/test/java/hu/blackbelt/openapi/JakartaOutputTest.java: public static final TemporaryFolder OUTPUT = new TemporaryFolder()`

- `src/test/java/hu/blackbelt/openapi/JakartaOutputTest.java: public static void generate()`

- `src/test/java/hu/blackbelt/openapi/JakartaOutputTest.java: public void generatedFilesDoNotUseOldApis()`

- `src/test/java/hu/blackbelt/openapi/JakartaOutputTest.java: public void generatedCodeUsesJakarta()`

- `src/test/java/hu/blackbelt/openapi/JakartaOutputTest.java: public void generatedPomTargetsCxf4()`


**Files changed:** 17

- `AGENTS.md`

- `README.md`

- `llms.txt`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../karaf45-jakarta-runtime/specs/codegen/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `pom.xml`

- `.../codegen/JavaCXFClientOsgiDsCodegen.java`

- `.../resources/JavaJaxRS/cxf/osgi/ds/api.mustache`

- `.../JavaJaxRS/cxf/osgi/ds/api_test.mustache`

- `.../resources/JavaJaxRS/cxf/osgi/ds/model.mustache`

- `.../cxf/osgi/ds/modelServiceActivator.mustache`

- `.../resources/JavaJaxRS/cxf/osgi/ds/pojo.mustache`

- `.../resources/JavaJaxRS/cxf/osgi/ds/pom.mustache`

- `.../hu/blackbelt/openapi/JakartaOutputTest.java`


### osgi-asciidoc-converter


**Files changed:** 8

- `AGENTS.md`

- `llms.txt`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../karaf45-jakarta-runtime/specs/itest/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `pom.xml`


### osgi-configuration-mapper

**API Surface:**

- `src/test/java/hu/blackbelt/configuration/mapper/DefaultTemplatedConfigSetTest.java: public void init() throws IOException, InvalidSyntaxException, InterruptedException`


**Files changed:** 12

- `AGENTS.md`

- `CONTRIBUTING.md`

- `README.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/configuration-mapper/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `pom.xml`

- `src/main/bindings/SkipElementProperties.xjc`

- `.../OsgiTemplatedConfigurationSetHandler.java`

- `.../mapper/DefaultTemplatedConfigSetTest.java`


### java-embedded-compiler


**Files changed:** 22

- `AGENTS.md`

- `CONTRIBUTING.md`

- `README.md`

- `java-embedded-compiler-ecj/pom.xml`

- `.../compiler/ecj/EclipseCompilerUtilTest.java`

- `.../rest/northwind/services/CategoryInfo.java`

- `.../rest/northwind/services/CategoryInfo.java`

- `.../src/test/resources/jakarta.ws.rs-api-4.0.0.jar`

- `.../src/test/resources/javax.ws.rs-api-2.1.1.jar`

- `java-embedded-compiler-jdt/pom.xml`

- `.../api/filemanager/JdtCompilerUtilTest.java`

- `.../rest/northwind/services/CategoryInfo.java`

- `.../rest/northwind/services/CategoryInfo.java`

- `.../src/test/resources/jakarta.ws.rs-api-4.0.0.jar`

- `.../src/test/resources/javax.ws.rs-api-2.1.1.jar`

- `llms.txt`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/integration-tests/spec.md`


### osgi-email


**Files changed:** 14

- `AGENTS.md`

- `README.md`

- `llms.txt`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/integration-tests/spec.md`

- `.../specs/karaf-features/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `osgi-email-itest/pom.xml`

- `.../src/test/resources/test-features.xml`

- `osgi-email-karaf-features/pom.xml`

- `.../src/main/feature/feature.xml`

- `pom.xml`


### judo-meta-jql


**Files changed:** 8

- `AGENTS.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/osgi-itest/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-jsl


**Files changed:** 7

- `AGENTS.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-zeta


**Files changed:** 12

- `AGENTS.md`

- `README.md`

- `docs/validation/architecture/overview.md`

- `docs/validation/reference/troubleshooting.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `.../java/hu/blackbelt/judo/zeta/itest/AGENTS.md`

- `osgi-itest/src/test/resources/AGENTS.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### osgi-filestore

**API Surface:**

- `filestore-servlet/src/main/java/hu/blackbelt/osgi/filestore/servlet/JakartaUploadContext.java: @Override`

- `filestore-servlet/src/main/java/hu/blackbelt/osgi/filestore/servlet/JakartaUploadContext.java: public String getCharacterEncoding()`

- `filestore-servlet/src/main/java/hu/blackbelt/osgi/filestore/servlet/JakartaUploadContext.java: @Override`

- `filestore-servlet/src/main/java/hu/blackbelt/osgi/filestore/servlet/JakartaUploadContext.java: public String getContentType()`

- `filestore-servlet/src/main/java/hu/blackbelt/osgi/filestore/servlet/JakartaUploadContext.java: @Override`

- `filestore-servlet/src/main/java/hu/blackbelt/osgi/filestore/servlet/JakartaUploadContext.java: public int getContentLength()`

- `filestore-servlet/src/main/java/hu/blackbelt/osgi/filestore/servlet/JakartaUploadContext.java: @Override`

- `filestore-servlet/src/main/java/hu/blackbelt/osgi/filestore/servlet/JakartaUploadContext.java: public long contentLength()`

- `filestore-servlet/src/main/java/hu/blackbelt/osgi/filestore/servlet/JakartaUploadContext.java: @Override`

- `filestore-servlet/src/main/java/hu/blackbelt/osgi/filestore/servlet/JakartaUploadContext.java: public InputStream getInputStream() throws IOException`

- `filestore-servlet/src/test/java/hu/blackbelt/osgi/filestore/servlet/MultipartLimitsTest.java: @Override`

- `filestore-servlet/src/test/java/hu/blackbelt/osgi/filestore/servlet/MultipartLimitsTest.java: public boolean isFinished()`

- `filestore-servlet/src/test/java/hu/blackbelt/osgi/filestore/servlet/MultipartLimitsTest.java: @Override`

- `filestore-servlet/src/test/java/hu/blackbelt/osgi/filestore/servlet/MultipartLimitsTest.java: public boolean isReady()`

- `filestore-servlet/src/test/java/hu/blackbelt/osgi/filestore/servlet/MultipartLimitsTest.java: @Override`

- `filestore-servlet/src/test/java/hu/blackbelt/osgi/filestore/servlet/MultipartLimitsTest.java: public void setReadListener(final ReadListener listener)`


**Files changed:** 25

- `AGENTS.md`

- `filestore-itest/pom.xml`

- `.../osgi/filestore/itest/FilestoreTest.java`

- `filestore-servlet/pom.xml`

- `.../hu/blackbelt/osgi/filestore/servlet/AGENTS.md`

- `.../filestore/servlet/AbstractUploadListener.java`

- `.../osgi/filestore/servlet/DownloadServlet.java`

- `.../filestore/servlet/JakartaUploadContext.java`

- `.../osgi/filestore/servlet/UploadAction.java`

- `.../osgi/filestore/servlet/UploadListener.java`

- `.../osgi/filestore/servlet/UploadServlet.java`

- `.../osgi/filestore/servlet/UploadUtils.java`

- `.../filestore/servlet/utils/CorsProcessor.java`

- `.../osgi/filestore/servlet/BlankTokenTest.java`

- `.../filestore/servlet/MultipartLimitsTest.java`

- `.../servlet/ServletConfigurationWarningTest.java`

- `.../osgi/filestore/servlet/WithoutOsgiTest.java`

- `.../filestore/servlet/utils/CorsProcessorTest.java`

- `llms.txt`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`


### judo-meta-asm


**Files changed:** 10

- `.github/CIFLOW.md`

- `AGENTS.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `openspec/project.md`

- `osgi-itest/src/test/resources/AGENTS.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-esm


**Files changed:** 10

- `AGENTS.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/esm-osgi-runtime/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `openspec/project.md`

- `osgi-itest/src/test/resources/AGENTS.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-jcl


**Files changed:** 8

- `AGENTS.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/osgi-itest/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-keycloak


**Files changed:** 11

- `AGENTS.md`

- `README.md`

- `llms.txt`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `openspec/project.md`

- `osgi-itest/src/test/resources/AGENTS.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-liquibase


**Files changed:** 9

- `AGENTS.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `openspec/project.md`

- `osgi-itest/pom.xml`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-measure


**Files changed:** 12

- `AGENTS.md`

- `model-test/src/test/resources/AGENTS.md`

- `model-test/src/test/resources/test-features.xml`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/measure-osgi/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `openspec/project.md`

- `osgi-itest/pom.xml`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-psm


**Files changed:** 8

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `osgi-itest/pom.xml`

- `osgi-itest/src/test/resources/AGENTS.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-query


**Files changed:** 11

- `AGENTS.md`

- `CONTRIBUTING.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/osgi-bundle/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `openspec/project.md`

- `osgi-itest/src/test/resources/AGENTS.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-rdbms


**Files changed:** 8

- `AGENTS.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `openspec/project.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-ui


**Files changed:** 11

- `AGENTS.md`

- `README.md`

- `llms.txt`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/osgi-itest/spec.md`

- `.../specs/runtime/osgi-and-cli/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-expression

**API Surface:**

- `osgi-itest/src/test/java/hu/blackbelt/judo/meta/expression/osgi/itest/KarafFeatureProvider.java: public static final String KARAF_VERSION = "4.5.1"`


**Files changed:** 10

- `AGENTS.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../karaf45-jakarta-runtime/specs/osgi/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `.../osgi/itest/KarafFeatureProvider.java`

- `osgi-itest/src/test/resources/AGENTS.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-expression-asm

**API Surface:**

- `osgi-itest/src/test/java/hu/blackbelt/judo/meta/expression/asm/osgi/itest/KarafFeatureProvider.java: public static final String KARAF_VERSION = "4.5.1"`


**Files changed:** 9

- `AGENTS.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `.../asm/osgi/itest/KarafFeatureProvider.java`

- `osgi-itest/src/test/resources/AGENTS.md`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-expression-esm

**API Surface:**

- `osgi-itest/src/test/java/hu/blackbelt/judo/meta/expression/esm/osgi/itest/KarafFeatureProvider.java: public static final String KARAF_VERSION = "4.5.1"`


**Files changed:** 10

- `AGENTS.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/osgi-itest/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `openspec/project.md`

- `.../esm/osgi/itest/KarafFeatureProvider.java`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-meta-expression-psm

**API Surface:**

- `osgi-itest/src/test/java/hu/blackbelt/judo/meta/expression/psm/osgi/itest/KarafFeatureProvider.java: public static final String KARAF_VERSION = "4.5.1"`


**Files changed:** 12

- `AGENTS.md`

- `README.md`

- `llms.txt`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/osgi-itest/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `openspec/project.md`

- `.../psm/osgi/itest/KarafFeatureProvider.java`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-psm-generator-jaxrs


**Files changed:** 19

- `AGENTS.md`

- `README.md`

- `.../main/resources/rest/api/rest.service.java.hbs`

- `.../rest/api/rest.service.operation.fragment.hbs`

- `.../rest/guice/guice-rest-provider.java.hbs`

- `.../rest/impl/application.config.impl.java.hbs`

- `.../resources/rest/impl/rest.service.impl.java.hbs`

- `.../main/resources/rest/impl/rest.utils.java.hbs`

- `.../rest/osgi/application.config.osgi.java.hbs`

- `judo-psm-generator-jaxrs-test/pom.xml`

- `.../generator/psm/jaxrs/test/CacheControlTest.java`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../karaf45-jakarta-runtime/specs/api/spec.md`

- `.../karaf45-jakarta-runtime/specs/guice/spec.md`

- `.../karaf45-jakarta-runtime/specs/osgi/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `pom.xml`


### judo-meta-script

**API Surface:**

- `osgi-itest/src/test/java/hu/blackbelt/judo/meta/script/osgi/itest/KarafFeatureProvider.java: public static final String KARAF_VERSION = "4.5.1"`


**Files changed:** 10

- `AGENTS.md`

- `README.md`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `.../specs/osgi-itest/spec.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `.../script/osgi/itest/KarafFeatureProvider.java`

- `osgi-itest/src/test/resources/test-features.xml`

- `pom.xml`


### judo-rdbms-schema


**Files changed:** 7

- `.../testupdateaction-backend/pom.xml`

- `.../judo/rdbms/schema/test/fixtures/AGENTS.md`

- `.../test/fixtures/RdbmsDatasourceFixture.java`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`


### judo-tatami-client


**Files changed:** 7

- `AGENTS.md`

- `.../pom.xml`

- `.../changes/karaf45-jakarta-runtime/.openspec.yaml`

- `openspec/changes/karaf45-jakarta-runtime/design.md`

- `.../changes/karaf45-jakarta-runtime/proposal.md`

- `openspec/changes/karaf45-jakarta-runtime/tasks.md`

- `pom.xml`



## Module: judo-runtime-core

### Module Architecture (from AGENTS.md)

# judo-runtime-core — module agent doctrine

## Module purpose

`judo-runtime-core` is the execution substrate a generated JUDO application
actually runs on: given the models a JUDO project produces (ASM, RDBMS,
expression, query, measure, liquibase, keycloak), this reactor supplies the
running machinery that turns those models into a live, transactional,
access-controlled service — no generated business code is emitted here, the
models are interpreted at runtime.

Six pillars carry that work, and they stack in this order:

- **Context and core abstractions** — `DataTypeManager` type coercion,
  identifier providers, metrics/cancellation tokens, payload traversal, and the
  runtime exception vocabulary. Everything below binds to these.
- **Query** — resolves JQL expressions against the ASM/expression metamodels
  into a database-agnostic query model (feature-by-feature translation, plus
  aggregation handling). It answers *what* to read, never *how*.
- **DAO / RDBMS layer** — the persistence engine. `dao-core` holds the
  model-driven CRUD contract (statement collection, value resolution, insert /
  update / delete processors); `dao-rdbms` turns the query model into real SQL
  via translators, mappers and statement executors, honouring a pluggable
  `Dialect`. HSQLDB and PostgreSQL supply the dialects; Liquibase supplies the
  schema the DAO expects to find.
- **Dispatcher** — the operation front door. It routes an inbound operation
  call to a bound behaviour (the generated CRUD/relation behaviours), applies
  the query mask, runs validation, resolves environment variables and
  sequences, and manages the transaction boundary. Consumers reach the runtime
  through the dispatcher, not through the DAO.
- **Access management, security, validation** — orthogonal gates the dispatcher
  invokes. `accessmanager-api` declares the permission contract, `accessmanager`
  decides per-behaviour authorisation, `security` holds the actor/token
  abstractions, the `security-keycloak*` modules realise them against Keycloak,
  and `validator` enforces model-declared constraints before a write lands.
- **Bootstrap and transport** — Guice and Spring Boot wirings that assemble all
  of the above into a runnable application, plus the JAX-RS / CXF / Jetty /
  Jackson layer that exposes it over HTTP.

What a consuming application gets: pick one DI stack (`*-guice-*` or
`*-spring-*`) and one database (`*-hsqldb` for dev, `*-postgresql` for
production), hand it the JUDO models, and it obtains a working DAO, dispatcher,
REST surface and security enforcement without writing persistence or routing
code itself.

Reactor coordinates: `hu.blackbelt.judo.runtime:judo-runtime-core-parent`,
packaging `pom`, Java 21, EPL-2.0, upstream
`https://github.com/BlackBeltTechnology/judo-runtime-core`.

## Reactor map

The root `pom.xml` declares its `<modules>` inside the `modules` profile, which
is active whenever `skipModules` is not `true` — so a plain build descends into
all 31 modules; `-DskipModules=true` builds the parent alone.

| Module | Role |
|---|---|
| `judo-runtime-core` | Bundle. Runtime-wide abstractions every other module binds to: type conversion, identifier providers, metrics + cancellation, payload traversal, exception vocabulary. |
| `judo-runtime-core-dao-core` | Bundle. Model-driven CRUD contract — collects statements from a payload graph, resolves values, orders insert/update/delete processing against the ASM↔RDBMS mapping. Database-neutral. |
| `judo-runtime-core-validator` | Bundle. Enforces model-declared constraints (required, range, pattern, uniqueness) before a write reaches the DAO; raises structured validation faults the dispatcher surfaces. |
| `judo-runtime-core-dao-rdbms` | Bundle. The SQL engine: translates the query model into dialect-parameterised SQL through translators/mappers/join models and runs it via statement executors. Defines the `Dialect` seam. |
| `judo-runtime-core-dao-rdbms-hsqldb` | Bundle. HSQLDB dialect — in-memory/embedded target for development and tests, including HSQLDB-specific query mappers. |
| `judo-runtime-core-dao-rdbms-postgresql` | Bundle. PostgreSQL dialect for production, adding PostgreSQL query mappers, sequence support and Liquibase snippets. |
| `judo-runtime-core-dao-rdbms-liquibase` | Bundle. Applies the generated Liquibase changelog so the physical schema matches the RDBMS model the DAO assumes. |
| `judo-runtime-core-query` | Bundle. `QueryFactory` (build via `Asm2Query` or restore of a persisted query model), `QueryModelLoadOrBuild` (auto/load/build decision), `CustomJoinDefinition`. The builder moved to `judo-tatami-asm2query` (judo-tatami-base); `judo-runtime-core-expression` was removed. Decides *what* to read. See change: persisted-query-model |
| `judo-runtime-core-dispatcher` | Bundle. Operation entry point: behaviour binding, query masking, environment/sequence resolution, transaction boundary, security handoff. Carries the ANTLR grammar for query masks. |
| `judo-runtime-core-accessmanager-api` | Bundle. Zero-dependency permission contract — the interface the dispatcher calls to ask "may this actor run this operation". |
| `judo-runtime-core-accessmanager` | Bundle. Default decision engine implementing that contract per generated behaviour. |
| `judo-runtime-core-security` | Bundle. Actor/token/claim abstractions and the identifier-to-actor resolution the dispatcher relies on; identity-provider-neutral. |
| `judo-runtime-core-security-keycloak` | Bundle. Realises the security abstractions against a Keycloak realm driven by the keycloak metamodel, with resilience4j-guarded admin calls. |
| `judo-runtime-core-security-keycloak-cxf` | Bundle. Binds the Keycloak adapter into the CXF request pipeline so a JAX-RS call arrives already authenticated. |
| `judo-runtime-core-jaxrs-cxf-server` | Bundle. CXF JAX-RS server bootstrap — publishes the model-derived endpoints on a CXF frontend with HTTP transport. |
| `judo-runtime-core-component` | Jar. Annotation processor turns OSGi annotations of an application into plain Java and a Guice module; small runtime connects, starts and stops these components without OSGi. |
| `judo-runtime-core-jackson` | Bundle. JSON codec for runtime payloads: serializers/deserializers for JUDO types plus the JSR-310/JSR-353/JDK8 datatype registrations. |
| `judo-runtime-core-jaxrs` | Bundle. Container-neutral JAX-RS providers mapping runtime faults and payloads onto HTTP semantics. |
| `judo-runtime-core-jaxrs-cxf` | Bundle. CXF-specific interceptors layered on those providers. |
| `judo-runtime-core-export-jxls` | Bundle. Renders dispatcher results into Excel workbooks via JXLS/POI for model-declared export operations. |
| `judo-runtime-core-guice` | Jar. The Guice assembly of the whole stack — core, DAO/RDBMS, dispatcher, accessmanager and security modules wired into one injector.`JudoModelLoader` digests the ASM, measure and expression files and locates `<name>-query.model`; `QueryFactoryProvider` restores or builds through `QueryModelLoadOrBuild` (`queryModelMode`). See `docs/persisted-query-model.md`. |
| `judo-runtime-core-guice-hsqldb` | Jar. Guice datasource wiring for HSQLDB (HikariCP + Atomikos JDBC transactions). |
| `judo-runtime-core-guice-postgresql` | Jar. Guice datasource wiring for PostgreSQL; tests run against a TestContainers Postgres. |
| `judo-runtime-core-guice-jetty` | Jar. Embedded Jetty server module so a Guice-assembled runtime serves HTTP standalone. |
| `judo-runtime-core-guice-filestore` | Jar. File store of a Guice-assembled runtime: filesystem, RDBMS or S3, upload/download tokens and servlets on the embedded Jetty. |
| `judo-runtime-core-guice-cxf` | Jar. Joins Guice, Jetty and CXF: JAX-RS frontend, CORS, logging/metrics features and Jackson providers on the injected runtime. |
| `judo-runtime-core-guice-keycloak` | Jar. Adds Keycloak-backed security to the Guice+CXF stack; integration-tested against a Keycloak container. |
| `judo-runtime-core-dependencies` | Pom. Dependency-management BOM pinning every runtime artifact and third-party version, so consumers import one coordinate instead of aligning versions by hand. |
| `judo-runtime-core-spring` | Jar. Spring Boot autoconfiguration of the runtime — beans for DAO, dispatcher, accessmanager and security, driven by application properties.Same query model restore as Guice, mode from `judo.queryModel.mode`, optional `PersistedQueryModel` bean. |
| `judo-runtime-core-spring-hsqldb` | Jar. Spring Boot autoconfiguration binding the runtime to an HSQLDB datasource. |
| `judo-runtime-core-spring-postgresql` | Jar. Spring Boot autoconfiguration binding the runtime to a PostgreSQL datasource. |
| `judo-runtime-core-guice-testkit` | Jar. Reusable test fixtures and harness for exercising a fully injected runtime — model fixtures, dispatcher/DAO assertions, container and stdout/env stubbing.The fixture's `QueryFactory` comes from `QueryModelLoadOrBuild` (`queryModelMode`). |

Packaging is not decorative: `bundle` modules are OSGi bundles built by the
Felix bundle plugin and must keep their exported-package surface sane;
integration/wiring modules (`guice-*`, `spring-*`, `jaxrs-cxf*`,
`security-keycloak*`, `export-jxls`) are plain jars; `-dependencies` is a
`pom`-only BOM.

## Build commands

Prerequisites: Java 21+, Maven 3.8.3+. Prefer the bundled wrapper (`./mvnw`).

```bash
# Full build with tests
mvn clean install

# Build without tests
mvn clean install -DskipTests

# Build without modules (parent only)
mvn clean install -DskipModules=true

# Run tests with coverage
mvn clean verify

# Generate Javadoc
mvn javadoc:javadoc

# SonarQube analysis
mvn sonar:sonar
```

### Testing

```bash
# All tests
mvn test

# Integration tests only
mvn verify

# Skip tests
mvn install -DskipTests

# Run specific test
mvn test -Dtest=ClassName
```

Test stack: JUnit 5 (Jupiter) 5.13.4, Mockito 5.25.0, Hamcrest 2.2, and
TestContainers 1.21.4 — the containerised suites bring up PostgreSQL and
Keycloak, so Docker must be available for `verify` on `guice-postgresql`,
`guice-cxf` and `guice-keycloak`. Test logging is configured by the
`logback-test.xml` in the reactor root.

### Release and utility profiles

```bash
# Sign artifacts (for releases)
mvn clean deploy -Psign-artifacts

# Deploy to Nexus (judong)
mvn clean deploy -Prelease-judong

# Deploy to Maven Central
mvn clean deploy -Prelease-central

# Local file-based deployment
mvn clean deploy -Prelease-dummy

# Update license headers
mvn license:format -Pupdate-source-code-license

# Generate documentation diagrams
mvn -Pgenerate-github-asciidoc-diagrams
```

| Profile | Effect |
|---|---|
| `modules` | Active unless `-DskipModules=true`. Supplies the 31-module `<modules>` list. |
| `sign-artifacts` | GPG-signs the produced artifacts. |
| `release-dummy` | Redirects distributionManagement to a local file URL for dry runs. |
| `release-judong` | Deploys to the judong Nexus. |
| `release-central` | Deploys to OSSRH / Maven Central. |
| `generate-github-asciidoc-diagrams` | Renders the AsciiDoc HTML docs and copies the generated gitflow diagrams. |
| `update-source-code-license` | Rewrites EPL-2.0 license headers across the sources. |

## Quick start

1. Clone and enter the repository:
   ```bash
   git clone https://github.com/BlackBeltTechnology/judo-runtime-core.git
   cd judo-runtime-core
   ```
2. Build it:
   ```bash
   ./mvnw clean install
   ```
3. Choose an integration framework — `judo-runtime-core-guice-*` for Guice,
   `judo-runtime-core-spring-*` for Spring Boot.
4. Choose a database — HSQLDB (`*-hsqldb`) for development, PostgreSQL
   (`*-postgresql`) for production.

## Technology stack

| Category | Technology | Version |
|---|---|---|
| JVM | Java | 21 (LTS) |
| Build | Maven | 3.8.3+ |
| Codegen | Lombok | 1.18.48 |
| DI | Google Guice | 5.1.0 |
| DI | Spring Framework | 6.2.7 |
| DI | Spring Boot | 3.5.0 |
| Web | Apache CXF | 4.2.5 |
| Web | Jetty (EE 10 servlet modules) | 12.1.14 |
| Web | Jakarta WS-RS API | 4.0.0 |
| Persistence | PostgreSQL Driver | 42.7.7 |
| Persistence | HSQLDB | 2.6.1 |
| Persistence | HikariCP | 5.0.0 |
| Persistence | Atomikos (XA) | 5.0.9 |
| Persistence | Liquibase | 4.9.1 |
| JSON | Jackson (+ jaxrs-json-provider, datatype-jsr310) | 2.17.2 |
| Security | Keycloak | 17.0.1 |
| Security | JOSE4j (JWT) | 0.7.2 |
| Expression | ANTLR | 4.5.1-1 |
| Expression | Epsilon Runtime | 2.8.0 |
| Testing | JUnit 5 (Jupiter) | 5.13.4 |
| Testing | Mockito | 5.25.0 |
| Testing | TestContainers | 1.21.4 |
| Testing | Hamcrest | 2.2 |
| Utility | Google Guava | 30.0-jre |
| Utility | Commons Lang3 | 3.6 |
| Utility | Reflections | 0.10.2 |
| Utility | Resilience4j | 2.0.2 |

Maven properties fix `UTF-8` source encoding and source/target level 21.

Metamodels consumed from the JUDO ecosystem: `judo-meta-asm` (abstract syntax),
`judo-meta-rdbms` (relational model), `judo-meta-expression`, `judo-meta-query`,
`judo-meta-liquibase` (schema), `judo-meta-keycloak` (IAM), `judo-meta-measure`
(measurement). Other ecosystem dependencies: `judo-dao-api` and
`judo-dispatcher-api` (interface contracts), `judo-sdk-common`, and
`judo-tatami-*` model transformations. External services this runtime talks to:
Keycloak, PostgreSQL/HSQLDB, Jetty, Apache CXF.

## CI/CD

GitHub Actions workflows live under `.github/workflows/`: the main CI pipeline
runs on pushes to `develop` and on PRs; a separate pipeline handles Dependabot
PRs; version bumping runs manually or on schedule; a release is created on push
to `master`, and release publication is triggered manually. Jobs run on the
self-hosted `judong` runner with a 30-minute timeout on Zulu JDK 21.

## Branching and commit policy

| Branch | Purpose |
|---|---|
| `develop` | Latest development version |
| `master` | Latest released version |
| `feature/JNG-*` | Feature development |
| `bugfix/JNG-*` | Bug fixes |
| `release/*` | Release preparation |
| `increment/*` | Version increments |

**Commit requirement:** every commit message must carry a JIRA ticket number
(`JNG-xxx`).

## Working agreements

1. Think the problem through first; read the relevant files in the codebase
   before proposing anything.
2. Check in before any major change and let the plan be verified.
3. Give a high-level explanation of what changed at every step.
4. Keep every task and code change as simple as possible — no massive or
   complex changes, minimal blast radius. Simplicity governs.
5. Maintain a documentation file describing how the architecture works, inside
   and out.
6. Never speculate about code you have not opened. If a specific file is
   referenced, read it before answering. Investigate the relevant files before
   answering questions about the codebase; make no claim about code without
   investigating unless certain. Grounded, hallucination-free answers only.
7. Implement with TDD: write or update the tests first to define expected
   behaviour, verify they fail, then write the minimal implementation that
   makes them pass.
8. Apply DRY: extract reusable logic into separate classes, utilities or
   components; when the same pattern appears in several places, refactor it
   into a shared helper.

See `README.adoc` for project documentation and `CONTRIBUTING.adoc` for the
contribution process. Licensed under EPL-2.0 (`LICENSE.txt`).

<!-- dox-doctrine -->
## Documentation Update Protocol (WRITE discipline)

Per-directory `AGENTS.md` files form a tree. Each directory `AGENTS.md` is the
per-file record for the files in that directory. This module-root `AGENTS.md`
holds doctrine + architecture pointers only — never a per-file index.

**Keep the root lean.** This file loads into every agent turn — every byte costs
tokens on every turn. A verbose root file buries the rules the model must follow
(signal dilution) and measurably degrades adherence; a lean file keeps doctrine
salient. Default assumption: your update does NOT belong in the root — route it
by the table below.

**Route every doc update by kind:**

| Kind of update | Goes in |
|---|---|
| New file in a directory, or its per-file detail / change history | Nearest directory `AGENTS.md`. Add a `` | `<basename>` | <purpose> | `` row, path-alphabetical. |
| Data flow, protocol, architecture rationale | `docs/architecture.md` or a `docs/<topic>.md` |
| End-user / developer setup | `README.md` |
| Cross-cutting rule every agent needs every turn (rare) | this module-root `AGENTS.md` |

**Read before editing (chain walk).** Before editing a file, read the nearest
`AGENTS.md` chain root→leaf so you know the file's recorded purpose, contracts,
and change history. Do not edit blind.

**Update after editing (closeout pass).** After changing a file, update its row
in the nearest directory `AGENTS.md`: find the file's row, update its purpose in
place; if absent, add it in path-alphabetical order. New directory → scaffold
its `AGENTS.md`. One row per file. The purpose carries a one-line summary, key
exported symbols, contracts/invariants, and `See change: <id>` history.

**Row style (caveman).** Short declarative fragments. Drop articles. Subject →
verb → object, present tense. One fact per row. Prefer concrete tokens (paths,
symbols, env vars) over prose. Keep identifiers verbatim.

**Size rule — split an over-large directory `AGENTS.md` file-based.** pi
auto-injects a directory `AGENTS.md` on every turn when cwd sits at/below it, so
an over-large directory `AGENTS.md` is not supported. Split it file-based: a row
exceeding the length threshold promotes to a per-file `<File>.AGENTS.md`
sidecar carrying that file's full detail (including every `See change:`). The
sidecar is pull-only — its name is not `AGENTS.md`, so pi never auto-injects it
— yet it stays search-indexed (`agents` doc_type). The directory `AGENTS.md`
keeps a one-line summary plus a `→ see `<File>.AGENTS.md`` pointer. Rows within
the threshold stay verbatim (lossless).

## Finding docs (READ discipline)

`kb_*` tools are faster and cheaper than raw search — they return a one-line
purpose + key exports per file, not raw bytes. **This fires on the ACTION, not
the intent** — before you `grep`/`rg` for a symbol, `cat`/read a file to learn
what it does, or chase an import, the kb call goes first. It fires **even
mid-task when you already know the file**; knowing the file does not exempt you.
When your reflex is the left column, run the right column instead:

| You're about to… | Do this FIRST instead |
|---|---|
| `grep -rn "SymbolName" src/` — find where a fn / type / const lives | `kb_search --doc-type agents "SymbolName"` — tree indexes key exports per file |
| `grep -rn "feature\|topic" src/` — how does X work / where's X handled | `kb_search "feature topic"` |
| `cat` / read a file just to learn its purpose before editing | `kb agents <path>` — one-line purpose + exports + change history |
| chase imports / callers across files | `kb_neighbors <path\|heading>` |
| read one doc section in full | `kb_get <path> <section>` |

**Fall-through (explicit):** if the kb call returns nothing relevant, `rg` /
source read is allowed — then add the missing directory `AGENTS.md` row per the
WRITE discipline. kb does NOT replace grep; it goes first.


## Design

## Context

The largest and riskiest step of the Java 25 work. It is done on Java 21, so that it can be released and used on its own.

## Goals / Non-Goals

**Goals:** the same application behaviour on Karaf 4.5, proven by the same tests.
**Non-Goals:** supporting `javax` and `jakarta` applications in one container.

## Decisions

**D1 One coordinated branch.** All modules move on one feature branch in rank order. Merging half of it would leave `develop` without a working platform. Pull requests merge upstream first, in one session.

**D2 Mechanical conversion first.** One commit per module contains only the scripted package change. Manual fixes follow in separate commits, so that reviewers can skip the first one. The script is `convert-jakarta.py`. Run on all 39 modules on 2026-12-30 it left two places for a manual change, and a second run changed nothing. It also removes the CXF features from `test-features.xml`: the tests of the model modules install them without need, and do not start on Karaf 4.5 with them.

**D3 Convert three APIs only.** `javax.ws.rs`, `javax.servlet` and `javax.xml.bind` become `jakarta`. The trial ran with everything else on `javax`: `annotation`, `inject`, `mail`, `json`, `validation`, `transaction`. OSGi `Import-Package` ranges, SCR descriptors, `feature.xml` files, templates (`*.hbs`) and string literals are converted too.

**D4 Old JAXB for libraries.** A library that needs `javax.xml.bind` gets it from the ServiceMix bundles, as in the trial. docx4j is the known open case (finding F13).

**D5 No maintenance of the old line.** Decided by Robert Csakany on 2026-12-30: no support for the old Karaf, so there are no maintenance branches. Published `javax` releases stay available, but get no fixes. Because of that, `develop` must stay releasable until all pull requests are ready: they are merged together, and the last release before the merge is named in the migration guide. The 18 modules whose published result changes get the next major version. The 20 script-only modules and `judo-meta-jsl` change only their tests and keep their version, because a new major version of a model would force everything that uses it to be rebuilt.

**D6 JNG-6488 step 3 comes first.** Guice 6 and Guava 33 change the same Karaf features. JNG-6488 is done.

**D7 One variant.** Only the Jakarta variant is published, no `javax` twin per release. `guice-cxf` and `guice-jetty` move to CXF 4 and Jetty 12 together with the rest, coordinated with `standalone-guice-runtime`, which is developed at the same time.

**D9 What the script alone is enough for.** Tried on JDK 21 with the published versions of the other modules: 20 modules build and pass their tests after the script. In 17 of them the log confirms Karaf 4.5.1. `judo-meta-query` and `mapper` pass, but keep no Karaf log. `judo-rdbms-schema` has no test in Karaf. `osgi-email`, `judo-tatami` and `judo-meta-jsl` need more, see their module tasks.

**D10 CXF features belong to `karaf-features`.** All other feature files for third-party libraries are there. The repository is `mvn:hu.blackbelt.karaf.features/apache-cxf-features/${karaf-features-version}/xml/features`; it replaces `mvn:org.apache.cxf.karaf/apache-cxf/...` and needs `jackson-features` next to it. The feature names stay the same, but only the ones JUDO uses exist.

**D11 Branch versions.** The local build uses the snapshots of the other modules, but CI uses the versions in `pom.xml`. After each group of ranks, the `<name>-version` properties of the next modules are set to the versions published from this branch (`..._feature_JNG_6548_Karaf45Jakarta`). Otherwise their CI runs with the old `develop` versions and fails. The release after the merge replaces them.

**D8 Known start problem.** Starts of Northwind sometimes stall, also on Karaf 4.4 (JNG-6526). A stalled start is repeated and counted, not treated as a failure of this change.

## Risks / Trade-offs

- Spring stays on 5.3, which gets no free updates any more. Spring 6 needs Jakarta transactions, but Pax TransX is still `javax`.
- PostgreSQL, the reference projects, frontends and performance were not part of the trial.
- Missing `Import-Package` changes only show at runtime. Integration tests must start every feature, not only compile.
- 39 modules on one branch drift from `develop`. The branch should be short-lived.

## Batch run

JDK 21. Expect stops: this change is not mechanical everywhere.

