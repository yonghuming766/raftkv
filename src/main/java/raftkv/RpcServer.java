package raftkv;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Listens for internal Raft RPCs and client requests on one TCP port. */
public final class RpcServer implements AutoCloseable {
    private final RaftNode node;
    private final int port;
    private final ServerSocket serverSocket;
    private final ExecutorService clients = Executors.newVirtualThreadPerTaskExecutor();
    private volatile boolean running;
    private Thread acceptor;

    public RpcServer(RaftNode node, int port) throws IOException {
        this.node = node;
        this.port = port;
        this.serverSocket = new ServerSocket();
        this.serverSocket.setReuseAddress(true);
        this.serverSocket.bind(new InetSocketAddress(port));
    }

    public void start() {
        running = true;
        acceptor = new Thread(this::acceptLoop, "raft-" + node.id() + "-acceptor");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket socket = serverSocket.accept();
                socket.setTcpNoDelay(true);
                clients.submit(() -> handle(socket));
            } catch (SocketException e) {
                if (running) {
                    System.err.println("RPC accept error: " + e);
                }
            } catch (Throwable t) {
                if (running) {
                    t.printStackTrace(System.err);
                }
            }
        }
    }

    private void handle(Socket socket) {
        try (socket) {
            ObjectInputStream in = new ObjectInputStream(new BufferedInputStream(socket.getInputStream()));
            Object request = in.readObject();
            Object reply = node.handleMessage(request);
            ObjectOutputStream out = new ObjectOutputStream(
                    new BufferedOutputStream(socket.getOutputStream()));
            out.writeObject(reply);
            out.flush();
        } catch (Throwable ignored) {
            // Client disconnects/timeouts are expected under fault injection.
        }
    }

    public int port() {
        return port;
    }

    @Override
    public void close() {
        running = false;
        try {
            serverSocket.close();
        } catch (IOException ignored) {
        }
        clients.shutdownNow();
    }
}
