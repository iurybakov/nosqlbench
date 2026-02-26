package io.nosqlbench.nb.api.engine.metrics.reporters;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.*;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

@Tag("accuracy")
@Tag("metrics")
class HttpMetricsServerTest {

    private HttpMetricsServer server;
    private int port;

    private final HttpClient client = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(1))
        .build();

    @AfterEach
    void cleanup() {
        if (server != null) {
            server.stop(Duration.ofSeconds(1));
        }
    }

    @Test
    void getReturns503WhenNoSnapshot() throws Exception {
        port = findFreePort();

        Supplier<byte[]> supplier = () -> null;

        server = new HttpMetricsServer(null, "127.0.0.1", port, 0, 4, supplier);
        server.start();

        HttpResponse<String> resp = client.send(
            HttpRequest.newBuilder(uri("/metrics")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );

        assertEquals(503, resp.statusCode());
        assertTrue(resp.body().contains("no metrics snapshot yet"));
        assertTrue(resp.headers().firstValue("Content-Type").orElse("").contains("text/plain"));
    }

    @Test
    void getReturns200WithPromHeadersAndBody() throws Exception {
        port = findFreePort();

        byte[] payload = "abc\n".getBytes();
        Supplier<byte[]> supplier = () -> payload;

        server = new HttpMetricsServer(null, "127.0.0.1", port, 0, 4, supplier);
        server.start();

        HttpResponse<byte[]> resp = client.send(
            HttpRequest.newBuilder(uri("/metrics")).GET().build(),
            HttpResponse.BodyHandlers.ofByteArray()
        );

        assertEquals(200, resp.statusCode());
        assertArrayEquals(payload, resp.body());

        String ct = resp.headers().firstValue("Content-Type").orElse("");
        assertTrue(ct.contains("text/plain"));
        assertTrue(ct.contains("version=0.0.4"));
        assertTrue(ct.contains("charset=utf-8"));

        assertEquals("no-cache", resp.headers().firstValue("Cache-Control").orElse(""));
        assertEquals("keep-alive", resp.headers().firstValue("Connection").orElse(""));
    }

    @Test
    void headReturns200AndNoBody() throws Exception {
        port = findFreePort();

        byte[] payload = "abc\n".getBytes();
        Supplier<byte[]> supplier = () -> payload;

        server = new HttpMetricsServer(null, "127.0.0.1", port, 0, 4, supplier);
        server.start();

        HttpResponse<byte[]> resp = client.send(
            HttpRequest.newBuilder(uri("/metrics"))
                .method("HEAD", HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofByteArray()
        );

        assertEquals(200, resp.statusCode());
        assertEquals(0, resp.body().length);
    }

    @Test
    void nonGetNonHeadReturns405WithAllowHeader() throws Exception {
        port = findFreePort();

        byte[] payload = "abc\n".getBytes();
        Supplier<byte[]> supplier = () -> payload;

        server = new HttpMetricsServer(null, "127.0.0.1", port, 0, 4, supplier);
        server.start();

        HttpResponse<String> resp = client.send(
            HttpRequest.newBuilder(uri("/metrics"))
                .POST(HttpRequest.BodyPublishers.ofString("x"))
                .build(),
            HttpResponse.BodyHandlers.ofString()
        );

        assertEquals(405, resp.statusCode());
        assertEquals("GET, HEAD", resp.headers().firstValue("Allow").orElse(""));
        assertTrue(resp.body().contains("method not allowed"));
    }

    @Test
    void unknownPathReturns404() throws Exception {
        port = findFreePort();

        Supplier<byte[]> supplier = () -> null;

        server = new HttpMetricsServer(null, "127.0.0.1", port, 0, 4, supplier);
        server.start();

        HttpResponse<String> resp = client.send(
            HttpRequest.newBuilder(uri("/nope")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );

        assertEquals(404, resp.statusCode());
    }

    @Test
    void concurrencyLimitReturns429WhenExceeded() throws Exception {
        port = findFreePort();

        CountDownLatch supplierEntered = new CountDownLatch(1);
        CountDownLatch releaseSupplier = new CountDownLatch(1);

        Supplier<byte[]> blockingSupplier = () -> {
            supplierEntered.countDown();
            try {
                // keep the handler busy so the semaphore permit is held
                if (!releaseSupplier.await(3, TimeUnit.SECONDS)) {
                    throw new RuntimeException("test timeout waiting to release supplier");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
            return "ok\n".getBytes();
        };

        server = new HttpMetricsServer(null, "127.0.0.1", port, 0, 1, blockingSupplier);
        server.start();

        CompletableFuture<HttpResponse<String>> first = client
            .sendAsync(HttpRequest.newBuilder(uri("/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString());

        assertTrue(supplierEntered.await(2, TimeUnit.SECONDS), "First request never reached supplier");

        // Second request should be rejected quickly with 429
        HttpResponse<String> second = client.send(
            HttpRequest.newBuilder(uri("/metrics")).GET().build(),
            HttpResponse.BodyHandlers.ofString()
        );

        assertEquals(429, second.statusCode());
        assertTrue(second.body().contains("too many concurrent requests"));

        releaseSupplier.countDown();

        HttpResponse<String> firstResp = first.get(3, TimeUnit.SECONDS);
        assertEquals(200, firstResp.statusCode());
        assertTrue(firstResp.body().contains("ok"));
    }

    @Test
    void startAndStopAreIdempotent() {
        port = findFreePort();

        Supplier<byte[]> supplier = () -> null;;

        server = new HttpMetricsServer(null, "127.0.0.1", port, 0, 2, supplier);

        assertDoesNotThrow(server::start);
        assertDoesNotThrow(server::start); // no-op second start

        assertDoesNotThrow(() -> server.stop(Duration.ofSeconds(1)));
        assertDoesNotThrow(() -> server.stop(Duration.ofSeconds(1))); // no-op second stop
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    private static int findFreePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new RuntimeException("Unable to find a free port", e);
        }
    }
}
