package dev.ledger;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Runs the packaged application jar as a separate OS process, so a test can SIGKILL it. */
final class AppProcess implements AutoCloseable {
    final int port;
    private final Path log;
    private Process process;

    AppProcess(int port, Path log) {
        this.port = port;
        this.log = log;
    }

    static Path jar() throws Exception {
        try (var files = Files.list(Path.of("target"))) {
            return files.filter(p -> p.toString().endsWith(".jar") && !p.toString().endsWith("-plain.jar"))
                    .findFirst().orElseThrow(() -> new IllegalStateException("run `mvn verify` so the jar exists"));
        }
    }

    AppProcess start(String... extraArgs) throws Exception {
        List<String> cmd = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar", jar().toString(), "--server.port=" + port));
        cmd.addAll(List.of(extraArgs));
        process = new ProcessBuilder(cmd).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile())).start();
        HttpClient http = HttpClient.newHttpClient();
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        while (System.nanoTime() < deadline) {
            if (!process.isAlive()) {
                throw new IllegalStateException("app exited during startup, see " + log);
            }
            try {
                var res = http.send(HttpRequest.newBuilder(URI.create(base() + "/accounts/0")).build(),
                        HttpResponse.BodyHandlers.discarding());
                if (res.statusCode() == 200) {
                    return this;
                }
            } catch (java.io.IOException notYet) {
                // not listening yet
            }
            Thread.sleep(250);
        }
        throw new IllegalStateException("app did not become ready, see " + log);
    }

    String base() {
        return "http://localhost:" + port;
    }

    /** SIGKILL: no shutdown hooks, no graceful drain, in-flight transactions are cut off. */
    void kill() throws InterruptedException {
        process.destroyForcibly();
        process.waitFor();
    }

    long pid() {
        return process.pid();
    }

    @Override
    public void close() throws InterruptedException {
        if (process != null && process.isAlive()) {
            process.destroy();
            process.waitFor();
        }
    }

    static Path logFile(String name) {
        File dir = new File("target/it-logs");
        dir.mkdirs();
        return dir.toPath().resolve(name + ".log");
    }
}
