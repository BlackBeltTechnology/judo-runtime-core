package hu.blackbelt.judo.runtime.core.guice.dispatcher;

import com.google.inject.Provider;
import hu.blackbelt.judo.runtime.core.dispatcher.OperationCallInterceptor;
import hu.blackbelt.judo.runtime.core.dispatcher.OperationCallInterceptorProvider;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public class OperationCallInterceptorProviderProvider implements Provider<OperationCallInterceptorProvider> {
    @Override
    public OperationCallInterceptorProvider get() {
        final List<OperationCallInterceptor> interceptors = new CopyOnWriteArrayList<>();

        return new OperationCallInterceptorProvider() {
            @Override
            public List<OperationCallInterceptor> getCallOperationInterceptors() {
                return interceptors;
            }
        };
    }
}
