package io.nosqlbench.nb.api.engine.metrics.reporters;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Minimal embedded HTTP server for Prometheus scrape.
 * - Only GET/HEAD /metrics
 * - Binds to 127.0.0.1 by default
 * - Fixed-size executor
 * - Optional concurrency limit
 */
final class HttpMetricsServer {

    private static final String PROM_CONTENT_TYPE =
        "text/plain; version=0.0.4; charset=utf-8";

    private final String bindAddress;
    private final String urlPath;
    private final int port;
    private final int backlog;
    private final int maxConcurrentRequests;
    private final Supplier<byte[]> metricsSupplier;

    private HttpServer server;
    private ExecutorService executor;
    private Semaphore concurrencyLimit;
    private final AtomicBoolean started = new AtomicBoolean(false);

    HttpMetricsServer(
        String bindAddress,
        String urlPath,
        int port,
        int backlog,
        int maxConcurrentRequests,
        Supplier<byte[]> metricsSupplier
    ) {
        this.bindAddress = Objects.requireNonNull(bindAddress);
        this.urlPath = urlPath == null ? "/metrics" : urlPath;
        this.port = port;
        this.backlog = backlog;
        this.maxConcurrentRequests = maxConcurrentRequests;
        this.metricsSupplier = Objects.requireNonNull(metricsSupplier);
    }

    void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        try {
            InetSocketAddress addr =
                new InetSocketAddress(bindAddress, port);

            server = HttpServer.create(addr, backlog);

            executor = Executors.newFixedThreadPool(
                Math.max(1, maxConcurrentRequests),
                daemonThreadFactory()
            );

            concurrencyLimit = new Semaphore(maxConcurrentRequests);

            server.createContext(urlPath, new MetricsHandler());
            server.setExecutor(executor);
            server.start();

            System.out.printf(
                "NB metrics HTTP server started on http://%s:%d%s%n",
                bindAddress, port, urlPath
            );

        } catch (IOException e) {
            started.set(false);
            throw new RuntimeException(
                "Failed to start metrics HTTP server", e
            );
        }
    }

    void stop(Duration timeout) {
        if (!started.compareAndSet(true, false)) {
            return;
        }
        if (server != null) {
            // delay in seconds
            server.stop((int) timeout.toSeconds());
        }
        if (executor != null) {
            executor.shutdown();
        }
        System.out.println("NB metrics HTTP server stopped");
    }

    private final class MetricsHandler implements HttpHandler {

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if (!concurrencyLimit.tryAcquire()) {
                sendPlainText(
                    exchange,
                    429,
                    "too many concurrent requests\n"
                );
                return;
            }
            try {
                handleInternal(exchange);
            } finally {
                concurrencyLimit.release();
            }
        }

        private void handleInternal(HttpExchange exchange)
            throws IOException {

            final String method = exchange.getRequestMethod();
            final String path = exchange.getRequestURI().getPath();

            if (!HttpMetricsServer.this.urlPath.equals(path)) {
                sendPlainText(exchange, 404, "not found\n");
                return;
            }

            if (!method.equals("GET") && !method.equals("HEAD")) {
                exchange.getResponseHeaders()
                    .add("Allow", "GET, HEAD");
                sendPlainText(exchange, 405, "method not allowed\n");
                return;
            }

            byte[] body = metricsSupplier.get();

            if (body == null) {
                sendPlainText(
                    exchange,
                    503,
                    "no metrics snapshot yet\n"
                );
                return;
            }

            Headers headers = exchange.getResponseHeaders();
            headers.set("Content-Type", PROM_CONTENT_TYPE);
            headers.set("Cache-Control", "no-cache");
            headers.set("Connection", "keep-alive");

            if (method.equals("HEAD")) {
                exchange.sendResponseHeaders(200, -1);
                return;
            }

            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        }
    }

    private static void sendPlainText(
        HttpExchange exchange,
        int status,
        String body
    ) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        Headers headers = exchange.getResponseHeaders();
        headers.set(
            "Content-Type",
            "text/plain; charset=utf-8"
        );
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static ThreadFactory daemonThreadFactory() {
        return r -> {
            Thread t = new Thread(r);
            t.setName("nb-metrics-http-" + t.threadId());
            t.setDaemon(true);
            return t;
        };
    }
}
