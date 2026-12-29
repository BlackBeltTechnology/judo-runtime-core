package hu.blackbelt.judo.runtime.core.guice.testkit.util;

import java.util.Map;

/**
 * This takes control of the environment variables. While there are maps of mock environment variables,
 * the getenv functions will be directed at them. Otherwise, the original environment is returned.
 *
 * The interception is done by System Stubs. {@code Mockito.mockStatic} cannot be used for it: Mockito does not
 * intercept the package-private methods of {@code java.*} classes, and {@code java.lang.ProcessEnvironment}
 * has only such methods.
 */
public class EnvironmentVariableMocker {

    /**
     * Install the interception of the environment. It can be called more than once.
     */
    public static synchronized void initMocked() {
        // The static initializer of the delegate installs the interceptor, any call triggers it.
        uk.org.webcompere.systemstubs.environment.EnvironmentVariableMocker.remove(null);
    }

    /**
     * Drop all sets of mock environment variables, so the original environment is visible again.
     */
    public static synchronized void deinitMocked() {
        while (!pop()) {
            // pop() returns true when no set is left
        }
    }

    /**
     * Attach a map as the mutable replacement environment variables for now. This can be done
     * multiple times and each time the replacement will supersede the maps before. Then when {@link #pop()}
     * is called, we'll rollback to the previous.
     * @param newEnvironmentVariables the mutable map - note: this will be populated by the current
     *                                environment
     */
    public static synchronized void connect(Map<String, String> newEnvironmentVariables) {
        uk.org.webcompere.systemstubs.environment.EnvironmentVariableMocker.connect(newEnvironmentVariables);
    }

    /**
     * Remove the latest set of mock environment variables. This will run all the way to empty, after which
     * the original environment is returned by the getenv functions again.
     * @return true if mocking has now stopped
     */
    public static synchronized boolean pop() {
        return uk.org.webcompere.systemstubs.environment.EnvironmentVariableMocker.pop();
    }

    /**
     * A safer form - allows us to remove the specific map that we want to
     * @param theOneToPop the map to remove
     * @return true if removed
     */
    public static synchronized boolean remove(Map<String, String> theOneToPop) {
        return uk.org.webcompere.systemstubs.environment.EnvironmentVariableMocker.remove(theOneToPop);
    }
}
