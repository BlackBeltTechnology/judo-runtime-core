package hu.blackbelt.judo.runtime.core.dispatcher;

import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.runtime.core.dispatcher.behaviours.InterceptorCallBusinessException;
import org.eclipse.emf.ecore.EOperation;

import java.util.concurrent.CompletableFuture;

public class CallInterceptorUtil<P, R> {

    private final Class<P> parameterType;
    private final Class<R> returnType;

    private final AsmModel asmModel;
    private final EOperation operation;
    private final OperationCallInterceptorProvider interceptorProvider;

    @SuppressWarnings({"unchecked"})
    public CallInterceptorUtil(Class<? super P> parameterType, Class<? super R> returnType, AsmModel asmModel,
                               EOperation operation,
                               OperationCallInterceptorProvider interceptorProvider) {
        this.parameterType = (Class<P>) parameterType;
        this.returnType = (Class<R>) returnType;
        this.asmModel = asmModel;
        this.operation = operation;
        this.interceptorProvider = interceptorProvider;

    }

    public boolean shouldCallOriginal() {
        boolean callDecorated = true;
        for (OperationCallInterceptor interceptor : interceptorProvider.getInterceptorsForOperation(asmModel, operation)) {
            callDecorated = callDecorated & !interceptor.ignoreDecoratedCall();
        }
        return callDecorated;
    }


    /**
     * Every interceptor gets the value of the previous one. Async interceptors get it too, but cannot change it.
     */
    public P preCallInterceptors(P inputParameter) throws InterceptorCallBusinessException {
        P ret = inputParameter;
        for (OperationCallInterceptor interceptor : interceptorProvider.getInterceptorsForOperation(asmModel, operation)) {
            final P current = ret;
            if (interceptor.async()) {
                CompletableFuture.runAsync(() -> interceptor.preCall(operation, current));
            } else {
                ret = checkType(parameterType, interceptor.preCall(operation, current));
            }
        }
        return ret;
    }

    /**
     * Every interceptor gets the result of the previous one. Async interceptors get it too, but cannot change it.
     */
    public R postCallInterceptors(P inputParameter, R returnPayload) throws InterceptorCallBusinessException {
        R ret = returnPayload;
        for (OperationCallInterceptor interceptor : interceptorProvider.getInterceptorsForOperation(asmModel, operation)) {
            final R current = ret;
            if (interceptor.async()) {
                CompletableFuture.runAsync(() -> interceptor.postCall(operation, inputParameter, current));
            } else {
                ret = checkType(returnType, interceptor.postCall(operation, inputParameter, current));
            }
        }
        return ret;
    }

    private static <T> T checkType(Class<T> type, Object value) {
        if (value != null && !type.isInstance(value)) {
            throw new IllegalArgumentException("The interceptor call return type: " + value.getClass().getName()
                    + " does not match with expected type: " + type.getName());
        }
        return type.cast(value);
    }

}
