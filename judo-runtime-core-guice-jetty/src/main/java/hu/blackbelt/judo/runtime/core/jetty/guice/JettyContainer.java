package hu.blackbelt.judo.runtime.core.jetty.guice;

import lombok.Builder;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.jetty.ee10.servlet.ServletContextHandler;
import org.eclipse.jetty.ee10.servlet.SessionHandler;
import org.eclipse.jetty.server.Connector;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.util.thread.QueuedThreadPool;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * The embedded web server. Creating it does not open the port: servlets can be added first, {@link #start()} opens it.
 */
@Slf4j
public class JettyContainer {
    private final Server webServer;

    @Getter
    private final ServletContextHandler servletContextHandler;

    @Getter
    private final Integer port;

    @Getter
    private final String contextPath;

    @Getter
    private final Integer maxThreads;

    @Getter
    private final Integer minThreads;

    /** Seconds until an unused thread above {@link #minThreads} is closed. */
    @Getter
    private final Integer idleTimeout;

    /** Seconds running requests may take after {@link #stop()}. */
    @Getter
    private final Integer stopTimeout;

    public static class JettyContainerBuilder {
        Integer port = 8181;
        String contextPath = "/";
        Integer maxThreads = 100;
        Integer minThreads = 10;
        Integer idleTimeout = 120;
        Integer stopTimeout = 10;
    }

    @Builder
    public JettyContainer(int port,
                            String contextPath,
                            Integer maxThreads,
                            Integer minThreads,
                            Integer idleTimeout,
                            Integer stopTimeout) {
        this.port = port > 0 ? port : 8080;
        this.contextPath = contextPath;
        this.maxThreads = maxThreads;
        this.minThreads = minThreads;
        this.idleTimeout = idleTimeout;
        this.stopTimeout = stopTimeout;

        webServer = new Server(new QueuedThreadPool(maxThreads, minThreads, Math.toIntExact(TimeUnit.SECONDS.toMillis(idleTimeout))));
        webServer.setStopTimeout(TimeUnit.SECONDS.toMillis(stopTimeout));
        webServer.setConnectors(assembleConnectors(this.port, webServer));
        servletContextHandler = new ServletContextHandler(ServletContextHandler.SESSIONS);
        servletContextHandler.setContextPath(contextPath);
        servletContextHandler.setSessionHandler(new SessionHandler());
        webServer.setHandler(servletContextHandler);
    }

    /**
     * Opens the port. Does nothing if the server is already running.
     */
    public void start() {
        try {
            webServer.start();
            log.info(String.format("HTTP Server now running on http://localhost:%s", port));
        } catch (Exception e) {
            stop();
            throw new IllegalStateException("Unable to start the web server on port " + port, e);
        }
    }

    public boolean isRunning() {
        return webServer.isRunning();
    }

    /**
     * Accepts no more requests and waits {@link #stopTimeout} seconds for the running ones, then interrupts them.
     */
    public void stop() {
        try {
            // also after a failed start: the threads of the pool are not daemons
            webServer.stop();
        } catch (Exception e) {
            log.error("Unable to stop the running server.", e);
        }
    }

    protected Connector[] assembleConnectors(final int port, final Server server) {
        if (port == 0) {
            throw new IllegalArgumentException("The arguments is null.");
        }
        final List<Connector> connectors = new ArrayList<>();
        final ServerConnector httpConnector = new ServerConnector(server);
        httpConnector.setPort(port);
        connectors.add(httpConnector);
        if (connectors.isEmpty()) {
            throw new RuntimeException("No controllers defined, even though they were expected to be.");
        }
        return connectors.toArray(new Connector[connectors.size()]);
    }
}