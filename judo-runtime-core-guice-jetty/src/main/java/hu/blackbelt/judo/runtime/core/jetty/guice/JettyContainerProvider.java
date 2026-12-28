package hu.blackbelt.judo.runtime.core.jetty.guice;

import com.google.inject.Inject;
import com.google.inject.Provider;
import hu.blackbelt.judo.runtime.core.jetty.guice.JudoJettyModule.JudoJettyModuleConfiguration;


public class JettyContainerProvider implements Provider<JettyContainer> {

    @Inject(optional = true)
    @JettyConfigurations.JettyServerPort
    private Integer port = JudoJettyModuleConfiguration.DEFAULT.getJettyServerPort();

    @Inject(optional = true)
    @JettyConfigurations.JettyServerContextPath
    private String contextPath = JudoJettyModuleConfiguration.DEFAULT.getJettyContextPath();

    @Inject(optional = true)
    @JettyConfigurations.JettyServerMaxThreads
    private Integer maxThreads = JudoJettyModuleConfiguration.DEFAULT.getMaxThreads();

    @Inject(optional = true)
    @JettyConfigurations.JettyServerMinThreads
    private Integer minThreads = JudoJettyModuleConfiguration.DEFAULT.getMinThreads();

    @Inject(optional = true)
    @JettyConfigurations.JettyServerIdleTimeout
    private Integer idleTimeout = JudoJettyModuleConfiguration.DEFAULT.getIdleTimeout();

    @Inject(optional = true)
    @JettyConfigurations.JettyServerStopTimeout
    private Integer stopTimeout = JudoJettyModuleConfiguration.DEFAULT.getStopTimeout();

    @Inject(optional = true)
    @JettyConfigurations.JettyServerAutoStart
    private Boolean autoStart = JudoJettyModuleConfiguration.DEFAULT.getAutoStart();

    @Override
    public JettyContainer get() {
        final JettyContainer container = JettyContainer.builder()
                .port(port)
                .contextPath(contextPath)
                .maxThreads(maxThreads)
                .minThreads(minThreads)
                .idleTimeout(idleTimeout)
                .stopTimeout(stopTimeout)
                .build();
        if (autoStart) {
            container.start();
        }
        return container;
    }
}
