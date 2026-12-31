package hu.blackbelt.judo.runtime.core.dispatcher;

import hu.blackbelt.judo.meta.asm.runtime.AsmModel;
import hu.blackbelt.judo.meta.asm.runtime.AsmUtils;
import hu.blackbelt.judo.runtime.core.dispatcher.behaviours.InterceptorCallBusinessException;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.emf.ecore.EOperation;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

@Slf4j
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
                runAsync(interceptor, "preCall", () -> interceptor.preCall(operation, current));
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
                runAsync(interceptor, "postCall", () -> interceptor.postCall(operation, inputParameter, current));
            } else {
                ret = checkType(returnType, interceptor.postCall(operation, inputParameter, current));
            }
        }
        return ret;
    }

    /** Nobody waits for the result, so an exception would be lost without this log entry. */
    private void runAsync(OperationCallInterceptor interceptor, String phase, Runnable call) {
        CompletableFuture.runAsync(call).whenComplete((result, exception) -> {
            if (exception != null) {
                log.error("Async interceptor '{}' failed in {} of {}", interceptor.getName(), phase,
                        operationName(),
                        exception instanceof CompletionException && exception.getCause() != null ? exception.getCause() : exception);
            }
        });
    }

    /** Must not fail: it is used where nobody would see the exception. */
    private String operationName() {
        if (operation == null || operation.getEContainingClass() == null || operation.getEContainingClass().getEPackage() == null) {
            return operation == null ? null : operation.getName();
        }
        return AsmUtils.getOperationFQName(operation);
    }

    private static <T> T checkType(Class<T> type, Object value) {
        if (value != null && !type.isInstance(value)) {
            throw new IllegalArgumentException("The interceptor call return type: " + value.getClass().getName()
                    + " does not match with expected type: " + type.getName());
        }
        return type.cast(value);
    }

}
