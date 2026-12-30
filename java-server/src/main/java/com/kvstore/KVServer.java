package com.kvstore;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

public class KVServer {
    static final ObjectMapper JSON = new ObjectMapper();
    static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2)).build();
    static final String NODE_ID = env("NODE_ID", "node-1");
    static final int PORT = Integer.parseInt(env("PORT", "8080"));
    static final String CONSISTENCY = env("CONSISTENCY", "QUORUM").toUpperCase(Locale.ROOT);
    static final int REPLICATION_FACTOR = Integer.parseInt(env("REPLICATION_FACTOR", "3"));
    static final List<String> NODES = parseNodes(env("NODES", "http://localhost:8080"));
    static final Store STORE;
    static {
        try {
            STORE = new Store(Path.of(env("DATA_FILE", "/data/store.tsv")));
        } catch (IOException e) {
            throw new ExceptionInInitializerError(e);
        }
    }
    static final Ring RING = new Ring(NODES, 100);

    public static void main(String[] args) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", PORT), 0);
        server.setExecutor(Executors.newFixedThreadPool(Integer.parseInt(env("HTTP_THREADS", "256"))));
        server.createContext("/", x -> {
            if (!"GET".equals(x.getRequestMethod()) || !("/".equals(x.getRequestURI().getPath()) || "/index.html".equals(x.getRequestURI().getPath()))) {
                respond(x, 404, Map.of("error", "Not found"));
                return;
            }
            try (InputStream in = KVServer.class.getResourceAsStream("/index.html")) {
                if (in == null) { respond(x, 500, Map.of("error", "Dashboard resource missing")); return; }
                byte[] page = in.readAllBytes();
                x.getResponseHeaders().set("Content-Type", "text/html; charset=utf-8");
                x.sendResponseHeaders(200, page.length);
                try (OutputStream out = x.getResponseBody()) { out.write(page); }
            }
        });
        server.createContext("/health", x -> respond(x, 200, Map.of("status", "ok", "node", NODE_ID)));
        server.createContext("/kv", KVServer::handleKV);
        server.createContext("/internal/replicate", KVServer::handleReplicate);
        server.createContext("/internal/record", x -> {
            String key = URLDecoder.decode(x.getRequestURI().getPath().substring("/internal/record/".length()), StandardCharsets.UTF_8);
            Record r = STORE.get(key);
            if (r == null) { respond(x, 404, Map.of("error", "not found")); return; }
            respond(x, 200, Map.of("value", r.value, "version", r.version, "deleted", r.deleted));
        });
        server.start();
        System.out.printf("KV node %s listening on %d; members=%s; consistency=%s%n",
                NODE_ID, PORT, NODES, CONSISTENCY);
    }

    static void handleKV(HttpExchange x) throws IOException {
        try {
            String method = x.getRequestMethod();
            String path = x.getRequestURI().getPath();
            String key = path.length() > 4 ? URLDecoder.decode(path.substring(4), StandardCharsets.UTF_8) : "";
            if (key.isBlank()) { respond(x, 400, Map.of("error", "Key is required")); return; }

            if ("PUT".equals(method)) {
                JsonNode body = JSON.readTree(x.getRequestBody());
                if (body == null || !body.has("value")) {
                    respond(x, 400, Map.of("error", "JSON body must contain value")); return;
                }
                String value = body.get("value").isTextual() ? body.get("value").asText() : body.get("value").toString();
                Record record = new Record(value, System.currentTimeMillis(), false);
                List<String> replicas = RING.replicas(key, Math.min(REPLICATION_FACTOR, NODES.size()));
                int successes = 0;
                for (String node : replicas) if (sendRecord(node, key, record)) successes++;
                int required = requiredAcks(replicas.size());
                if (successes < required) {
                    respond(x, 503, Map.of("error", "Insufficient replicas acknowledged write",
                            "acks", successes, "required", required));
                } else respond(x, 200, Map.of("status", "stored", "acks", successes, "required", required,
                        "consistency", CONSISTENCY));
                return;
            }

            if ("GET".equals(method)) {
                List<String> replicas = RING.replicas(key, Math.min(REPLICATION_FACTOR, NODES.size()));
                List<Record> found = new ArrayList<>();
                int responses = 0;
                for (String node : replicas) {
                    Record r = fetchRecord(node, key);
                    if (r != null) { responses++; found.add(r); }
                    else if (isReachableMissing(node, key)) responses++;
                }
                int required = requiredAcks(replicas.size());
                if (responses < required) {
                    respond(x, 503, Map.of("error", "Insufficient replicas responded", "responses", responses,
                            "required", required)); return;
                }
                if (found.isEmpty()) { respond(x, 404, Map.of("error", "Key not found")); return; }
                Record newest = found.stream().max(Comparator.comparingLong(a -> a.version)).orElseThrow();
                // Read repair: bring reachable replicas up to the newest observed version.
                for (String node : replicas) sendRecord(node, key, newest);
                if (newest.deleted) { respond(x, 404, Map.of("error", "Key not found")); return; }
                respond(x, 200, Map.of("key", key, "value", newest.value, "version", newest.version));
                return;
            }

            if ("DELETE".equals(method)) {
                Record tombstone = new Record("", System.currentTimeMillis(), true);
                List<String> replicas = RING.replicas(key, Math.min(REPLICATION_FACTOR, NODES.size()));
                int successes = 0;
                for (String node : replicas) if (sendRecord(node, key, tombstone)) successes++;
                int required = requiredAcks(replicas.size());
                if (successes < required) respond(x, 503, Map.of("error", "Insufficient replicas acknowledged delete",
                        "acks", successes, "required", required));
                else respond(x, 200, Map.of("status", "deleted", "acks", successes));
                return;
            }
            x.getResponseHeaders().set("Allow", "GET, PUT, DELETE");
            respond(x, 405, Map.of("error", "Method not allowed"));
        } catch (Exception e) {
            respond(x, 500, Map.of("error", e.getMessage() == null ? "Internal error" : e.getMessage()));
        }
    }

    static void handleReplicate(HttpExchange x) throws IOException {
        if (!"POST".equals(x.getRequestMethod())) { respond(x, 405, Map.of("error", "POST required")); return; }
        try {
            JsonNode b = JSON.readTree(x.getRequestBody());
            String key = b.path("key").asText();
            Record incoming = new Record(b.path("value").asText(""), b.path("version").asLong(),
                    b.path("deleted").asBoolean(false));
            if (key.isBlank()) { respond(x, 400, Map.of("error", "key required")); return; }
            STORE.putIfNewer(key, incoming);
            respond(x, 200, Map.of("status", "replicated"));
        } catch (Exception e) { respond(x, 400, Map.of("error", "Invalid replication payload")); }
    }

    static int requiredAcks(int replicaCount) {
        return "ONE".equals(CONSISTENCY) ? 1 : (replicaCount / 2) + 1;
    }

    static boolean sendRecord(String node, String key, Record r) {
        try {
            if (isLocal(node)) { STORE.putIfNewer(key, r); return true; }
            ObjectNode body = JSON.createObjectNode().put("key", key).put("value", r.value)
                    .put("version", r.version).put("deleted", r.deleted);
            HttpRequest req = HttpRequest.newBuilder(URI.create(node + "/internal/replicate"))
                    .timeout(Duration.ofSeconds(3)).header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body.toString())).build();
            return HTTP.send(req, HttpResponse.BodyHandlers.ofString()).statusCode() == 200;
        } catch (Exception e) { return false; }
    }

    static Record fetchRecord(String node, String key) {
        if (isLocal(node)) return STORE.get(key);
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(node + "/internal/record/" +
                    URLEncoder.encode(key, StandardCharsets.UTF_8))).timeout(Duration.ofSeconds(3)).GET().build();
            HttpResponse<String> res = HTTP.send(req, HttpResponse.BodyHandlers.ofString());
            if (res.statusCode() == 404) return null;
            if (res.statusCode() != 200) return null;
            JsonNode b = JSON.readTree(res.body());
            return new Record(b.path("value").asText(""), b.path("version").asLong(), b.path("deleted").asBoolean());
        } catch (Exception e) { return null; }
    }

    static boolean isReachableMissing(String node, String key) {
        if (isLocal(node)) return true;
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(node + "/internal/record/" +
                    URLEncoder.encode(key, StandardCharsets.UTF_8))).timeout(Duration.ofSeconds(2)).GET().build();
            HttpResponse<String> res = HTTP.send(req, HttpResponse.BodyHandlers.ofString());
            return res.statusCode() == 404;
        } catch (Exception e) { return false; }
    }

    static void respond(HttpExchange x, int status, Object body) throws IOException {
        byte[] bytes = JSON.writeValueAsBytes(body);
        x.getResponseHeaders().set("Content-Type", "application/json");
        x.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        x.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = x.getResponseBody()) { out.write(bytes); }
    }

    static boolean isLocal(String node) {
        try {
            URI u = URI.create(node);
            String host = u.getHost();
            return node.contains(NODE_ID) || "localhost".equals(host) || "127.0.0.1".equals(host)
                    && PORT == (u.getPort() == -1 ? 80 : u.getPort());
        } catch (Exception e) { return false; }
    }

    static String env(String k, String d) { return System.getenv().getOrDefault(k, d); }
    static List<String> parseNodes(String s) {
        return Arrays.stream(s.split(",")).map(String::trim).filter(v -> !v.isEmpty()).distinct().toList();
    }

    record Record(String value, long version, boolean deleted) {}


    static class Store {
        private final Map<String, Record> data = new ConcurrentHashMap<>();
        private final Path file;

        Store(Path file) throws IOException {
            this.file = file;
            Files.createDirectories(file.toAbsolutePath().getParent());

            if (Files.exists(file)) {
                for (String line : Files.readAllLines(file)) {
                    try {
                        String[] p = line.split("\\t", -1);
                        String key = decode(p[0]);
                        String value = decode(p[1]);
                        Record record = new Record(
                            value,
                            Long.parseLong(p[2]),
                            Boolean.parseBoolean(p[3])
                        );

                        Record old = data.get(key);
                        if (old == null || record.version() > old.version()) {
                            data.put(key, record);
                        }
                    } catch (Exception ignored) {}
                }
            }
        }

        Record get(String key) {
            return data.get(key);
        }

        synchronized void putIfNewer(String key, Record record)
                throws IOException {

            Record old = data.get(key);

            // Avoid unnecessary disk writes during read repair.
            if (old != null && record.version() <= old.version()) {
                return;
            }

            String line = encode(key) + "\t"
                + encode(record.value()) + "\t"
                + record.version() + "\t"
                + record.deleted() + "\n";

            // Append instead of rewriting the entire database.
            Files.writeString(
                file,
                line,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND
            );

            data.put(key, record);
        }

        static String encode(String value) {
            return Base64.getEncoder().encodeToString(
                value.getBytes(StandardCharsets.UTF_8)
            );
        }

        static String decode(String value) {
            return new String(
                Base64.getDecoder().decode(value),
                StandardCharsets.UTF_8
            );
        }
    }

    static class Ring {
        private final SortedMap<Long, String> ring = new TreeMap<>();
        Ring(List<String> nodes, int virtualNodes) {
            for (String n : nodes) for (int i = 0; i < virtualNodes; i++) ring.put(hash(n + "#" + i), n);
        }
        List<String> replicas(String key, int count) {
            if (ring.isEmpty()) return List.of();
            SortedSet<Long> positions = new TreeSet<>();
            long h = hash(key);
            positions.addAll(ring.tailMap(h).keySet());
            positions.addAll(ring.headMap(h).keySet());
            LinkedHashSet<String> result = new LinkedHashSet<>();
            for (Long p : positions) {
                result.add(ring.get(p));
                if (result.size() == count) break;
            }
            return new ArrayList<>(result);
        }
        static long hash(String s) {
            try {
                byte[] b = MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
                long v = 0;
                for (int i = 0; i < 8; i++) v = (v << 8) | (b[i] & 0xffL);
                return v & Long.MAX_VALUE;
            } catch (Exception e) { throw new RuntimeException(e); }
        }
    }
}
