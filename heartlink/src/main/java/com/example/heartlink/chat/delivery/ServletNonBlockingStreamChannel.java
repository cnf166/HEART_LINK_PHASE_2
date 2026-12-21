package com.example.heartlink.chat.delivery;

import jakarta.servlet.AsyncContext;
import jakarta.servlet.AsyncEvent;
import jakarta.servlet.AsyncListener;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.WriteListener;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpStatus;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Servlet 6 non-blocking SSE transport adapter built on {@link AsyncContext}, {@link AsyncListener},
 * and {@link ServletOutputStream#setWriteListener(WriteListener)}.
 */
final class ServletNonBlockingStreamChannel implements NonBlockingStreamChannel {

    private final HttpServletRequest request;
    private final HttpServletResponse response;
    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final AtomicBoolean closeRequested = new AtomicBoolean(false);
    private final AtomicBoolean completed = new AtomicBoolean(false);
    private volatile AsyncContext asyncContext;
    private volatile ServletOutputStream outputStream;

    ServletNonBlockingStreamChannel(HttpServletRequest request, HttpServletResponse response) {
        this.request = request;
        this.response = response;
    }

    @Override
    public void start(Callbacks callbacks, long timeoutMs) throws IOException {
        response.setStatus(HttpStatus.OK.value());
        response.setContentType("text/event-stream");
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setHeader("Cache-Control", "no-cache, no-transform");
        response.setHeader("X-Accel-Buffering", "no");

        AsyncContext async = request.startAsync(request, response);
        async.setTimeout(timeoutMs);

        lifecycleLock.lock();
        try {
            this.asyncContext = async;
            if (closeRequested.get()) {
                completeNowLocked();
                return;
            }
        } finally {
            lifecycleLock.unlock();
        }

        async.addListener(new AsyncListener() {
            @Override
            public void onComplete(AsyncEvent event) {
                closeRequested.set(true);
                completed.set(true);
                callbacks.onComplete();
            }

            @Override
            public void onTimeout(AsyncEvent event) {
                callbacks.onTimeout();
                forceComplete();
            }

            @Override
            public void onError(AsyncEvent event) {
                callbacks.onError(event.getThrowable());
                forceComplete();
            }

            @Override
            public void onStartAsync(AsyncEvent event) {
                // No-op
            }
        });

        ServletOutputStream out = response.getOutputStream();
        this.outputStream = out;
        out.setWriteListener(new WriteListener() {
            @Override
            public void onWritePossible() {
                if (closeRequested.get()) {
                    // Stream is writable again; complete cleanly per Servlet 6 non-blocking contract.
                    forceComplete();
                    return;
                }
                callbacks.onWritePossible();
            }

            @Override
            public void onError(Throwable throwable) {
                callbacks.onError(throwable);
                forceComplete();
            }
        });
    }

    @Override
    public boolean isReady() {
        ServletOutputStream out = this.outputStream;
        return !closeRequested.get() && !completed.get() && out != null && out.isReady();
    }

    @Override
    public void write(byte[] bytes) throws IOException {
        ServletOutputStream out = this.outputStream;
        if (out == null || closeRequested.get() || completed.get()) {
            throw new IOException("Chat SSE stream is closed");
        }
        out.write(bytes);
    }

    @Override
    public void flush() throws IOException {
        ServletOutputStream out = this.outputStream;
        if (out == null || closeRequested.get() || completed.get()) {
            throw new IOException("Chat SSE stream is closed");
        }
        out.flush();
    }

    @Override
    public void complete(boolean backpressured) {
        lifecycleLock.lock();
        try {
            closeRequested.set(true);
            if (completed.get() || backpressured) {
                // When backpressured, avoid calling out.isReady() from a non-container thread and
                // avoid AsyncContext.complete() while a non-blocking write is pending; Tomcat will
                // invoke onWritePossible(), onError(), or onTimeout() to complete cleanly.
                return;
            }
            completeNowLocked();
        } finally {
            lifecycleLock.unlock();
        }
    }

    @Override
    public void scheduleContinuation(Runnable task) {
        if (closeRequested.get() || completed.get()) {
            return;
        }
        lifecycleLock.lock();
        try {
            if (closeRequested.get() || completed.get()) {
                return;
            }
            AsyncContext async = this.asyncContext;
            if (async != null) {
                try {
                    async.start(() -> {
                        if (!closeRequested.get() && !completed.get()) {
                            task.run();
                        }
                    });
                } catch (IllegalStateException ignored) {
                    // Async cycle already completed concurrently.
                }
            }
        } finally {
            lifecycleLock.unlock();
        }
    }

    private void forceComplete() {
        lifecycleLock.lock();
        try {
            closeRequested.set(true);
            completeNowLocked();
        } finally {
            lifecycleLock.unlock();
        }
    }

    private void completeNowLocked() {
        if (!completed.compareAndSet(false, true)) {
            return;
        }
        AsyncContext async = this.asyncContext;
        if (async != null) {
            try {
                async.complete();
            } catch (IllegalStateException ignored) {
                // Container already completed the async cycle.
            }
        }
    }
}
