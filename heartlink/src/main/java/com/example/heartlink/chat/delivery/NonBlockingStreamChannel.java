package com.example.heartlink.chat.delivery;

import java.io.IOException;

/**
 * Internal transport seam for non-blocking Servlet SSE output.
 * Production adapter wraps Servlet 6 {@code AsyncContext} + {@code ServletOutputStream.setWriteListener};
 * unit tests substitute a controllable fake channel that enforces {@code isReady()} before writes.
 */
interface NonBlockingStreamChannel {

    interface Callbacks {
        void onWritePossible();
        void onError(Throwable error);
        void onComplete();
        void onTimeout();
    }

    void start(Callbacks callbacks, long timeoutMs) throws IOException;

    boolean isReady();

    void write(byte[] bytes) throws IOException;

    void flush() throws IOException;

    /**
     * Requests stream termination. When {@code backpressured} is {@code true}, the implementation
     * must not call {@code ServletOutputStream.isReady()} from a non-container thread or invoke
     * {@code AsyncContext.complete()} while a non-blocking write is in flight; completion finishes
     * when the container delivers {@code onWritePossible()}, {@code onError()}, or {@code onTimeout()}.
     */
    void complete(boolean backpressured);

    void scheduleContinuation(Runnable task);
}
