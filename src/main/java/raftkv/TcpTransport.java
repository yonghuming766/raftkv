package raftkv;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** One-request-per-connection transport using Java serialization. */
public final class TcpTransport implements RaftTransport {
    public record Endpoint(int id, String host, int port) {
        public String address() {
            return host + ":" + port;
        }
    }

    private final Map<Integer, Endpoint> endpoints;
    private final int connectTimeoutMs;
    private final int readTimeoutMs;

    public TcpTransport(Map<Integer, Endpoint> endpoints) {
        this(endpoints, 700, 2_500);
    }

    public TcpTransport(Map<Integer, Endpoint> endpoints, int connectTimeoutMs, int readTimeoutMs) {
        this.endpoints = new LinkedHashMap<>(endpoints);
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
    }

    public static List<Endpoint> parsePeers(String csv) {
        if (csv == null || csv.isBlank()) {
            throw new IllegalArgumentException("Peers list is empty");
        }
        List<Endpoint> result = new ArrayList<>();
        String[] parts = csv.split(",");
        for (int i = 0; i < parts.length; i++) {
            String item = parts[i].trim();
            int colon = item.lastIndexOf(':');
            if (colon <= 0 || colon == item.length() - 1) {
                throw new IllegalArgumentException("Expected host:port, got: " + item);
            }
            String host = item.substring(0, colon);
            int port = Integer.parseInt(item.substring(colon + 1));
            result.add(new Endpoint(i, host, port));
        }
        return result;
    }

    public static Map<Integer, Endpoint> byId(List<Endpoint> endpoints) {
        Map<Integer, Endpoint> map = new LinkedHashMap<>();
        for (Endpoint endpoint : endpoints) {
            map.put(endpoint.id(), endpoint);
        }
        return map;
    }

    @Override
    public Object send(int peerId, Object request) throws Exception {
        Endpoint endpoint = endpoints.get(peerId);
        if (endpoint == null) {
            throw new IOException("Unknown peer " + peerId);
        }
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(endpoint.host(), endpoint.port()), connectTimeoutMs);
            socket.setSoTimeout(readTimeoutMs);
            socket.setTcpNoDelay(true);
            ObjectOutputStream out = new ObjectOutputStream(
                    new BufferedOutputStream(socket.getOutputStream()));
            out.writeObject(request);
            out.flush();
            ObjectInputStream in = new ObjectInputStream(
                    new BufferedInputStream(socket.getInputStream()));
            return in.readObject();
        }
    }
}
