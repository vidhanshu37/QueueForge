package com.pr_reviewer.queueforge.client;

import com.pr_reviewer.queueforge.protocol.Frame;
import com.pr_reviewer.queueforge.protocol.MessageType;
import com.pr_reviewer.queueforge.protocol.ProduceRequest;
import com.pr_reviewer.queueforge.protocol.ProduceResponse;

import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Scanner;

public class ProducerClient {

    private static final int CONNECT_TIMEOUT_MS = 2000;
    private static final int PRODUCE_TIMEOUT_MS = 5000;
    private static final int ACK_ALL_TIMEOUT_MS = 10000;
    private int currentTimeoutMs = -1;
    public static final int DEFAULT_ACK = -1;
    public static final long PRODUCER_ID = java.util.concurrent.ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
    private static final java.util.concurrent.atomic.AtomicLong SEQUENCE = new java.util.concurrent.atomic.AtomicLong();

    private final String host;
    private final int port;
    private Socket socket;
    private DataInputStream in;
    private DataOutputStream out;

    public ProducerClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public static long nextSequence() {
        return SEQUENCE.getAndIncrement();
    }

    public void connect() throws IOException {
        socket = new Socket();
        socket.connect(new InetSocketAddress(host, port), CONNECT_TIMEOUT_MS);
        socket.setTcpNoDelay(true);
        in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
        System.out.println("Connected to broker at " + host + ":" + port);
    }

    public ProduceResponse send(String topic, int partition, byte[] key, byte[] value) throws IOException {
        return send(topic, partition, key, value, DEFAULT_ACK);
    }

    public ProduceResponse send(String topic, int partition, byte[] key, byte[] value, int ack) throws IOException {
        if (ack == 0) {
            sendOnly(topic, partition, key, value, 0);
            flush();
            return new ProduceResponse(true, -1, null);
        }
        setReadTimeout(ack == -1 ? ACK_ALL_TIMEOUT_MS : PRODUCE_TIMEOUT_MS);
        ProduceRequest req = new ProduceRequest(topic, partition, key, value, ack);
        Frame frame = new Frame(MessageType.PRODUCE, req.encode());

        frame.writeTo(out);

        Frame responseFrame = Frame.readFrom(in);
        return ProduceResponse.decode(responseFrame.payload());
    }

    public ProduceResponse sendIdempotent(String topic, int partition, byte[] key, byte[] value, int ack,
                                          long producerId, long sequence) throws IOException {
        setReadTimeout(ack == -1 ? ACK_ALL_TIMEOUT_MS : PRODUCE_TIMEOUT_MS);
        ProduceRequest req = new ProduceRequest(topic, partition, key, value, ack, producerId, sequence);
        new Frame(MessageType.PRODUCE, req.encode()).writeTo(out);
        return ProduceResponse.decode(Frame.readFrom(in).payload());
    }

    public void sendOnly(String topic, int partition, byte[] key, byte[] value, int ack) throws IOException {
        setReadTimeout(ack == -1 ? ACK_ALL_TIMEOUT_MS : PRODUCE_TIMEOUT_MS);
        ProduceRequest req = new ProduceRequest(topic, partition, key, value, ack);
        new Frame(MessageType.PRODUCE, req.encode()).writeToNoFlush(out);
    }

    public void flush() throws IOException {
        out.flush();
    }

    public ProduceResponse readResponse() throws IOException {
        Frame responseFrame = Frame.readFrom(in);
        return ProduceResponse.decode(responseFrame.payload());
    }

    private void setReadTimeout(int ms) throws SocketException {
        if (ms != currentTimeoutMs) {
            socket.setSoTimeout(ms);
            currentTimeoutMs = ms;
        }
    }

    public void close() throws IOException {
        socket.close();
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.out.println("Usage: java ProducerClient <bootstrapServers> <topic>");
            return;
        }

        List<String> bootstrapServers = new ArrayList<>(Arrays.asList(args[0].split(",")));
        String topic = args[1];

        ProducerClient producer = connectToAny(bootstrapServers);

        System.out.println("=== Interactive Producer ===");
        System.out.println("Format: key:value OR value (key is optional)");
        System.out.println("Type 'exit' to quit.\n");

        Scanner scanner = new Scanner(System.in);
        System.out.print("> ");
        while (scanner.hasNextLine()) {
            String line = scanner.nextLine().trim();

            if (line.equalsIgnoreCase("exit")) {
                break;
            }
            if (line.isEmpty()) {
                System.out.print("> ");
                continue;
            }

            String key = null;
            String value;
            if (line.contains(":")) {
                String[] parts = line.split(":", 2);
                key = parts[0];
                value = parts[1];
            } else {
                value = line;
            }

            byte[] keyBytes = (key != null) ? key.getBytes("UTF-8") : null;
            byte[] valueBytes = value.getBytes("UTF-8");

            long seq = nextSequence();

            boolean sent = false;
            int attempts = 0;
            int maxAttempts = bootstrapServers.size() + 2;

            while (!sent && attempts < maxAttempts) {
                attempts++;
                try {
                    ProduceResponse resp = producer.sendIdempotent(topic, -1, keyBytes, valueBytes, DEFAULT_ACK, PRODUCER_ID, seq);

                    if (resp.success) {
                        System.out.println("Sent: " + value + " (offset=" + resp.offset + ")");
                        sent = true;
                    } else if (resp.errorCode == ProduceResponse.ERR_NOT_ENOUGH_REPLICAS) {
                        System.out.println("NOT_ENOUGH_REPLICAS: try later on");
                        try {
                            Thread.sleep(500);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        }
                    } else if (resp.errorCode == ProduceResponse.ERR_NOT_ENOUGH_REPLICAS_AFTER_APPEND) {
                        System.out.println("NOT_ENOUGH_REPLICAS_AFTER_APPEND: message has reached at leader");

                        break;
                    } else {
                        if (resp.leaderHint != null && !resp.leaderHint.isEmpty()) {
                            System.out.println("NOT_LEADER! Redirecting to: " + resp.leaderHint);
                            producer.close();
                            String[] hostPort = resp.leaderHint.split(":");
                            producer = new ProducerClient(hostPort[0], Integer.parseInt(hostPort[1]));
                            producer.connect();
                        } else {
                            System.out.println("No leader hint available (election in progress?), retrying via bootstrap list...");
                            producer.close();
                            producer = connectToAny(bootstrapServers);
                        }
                    }

                } catch (IOException e) {
                    System.out.println("Connection lost (" + e.getMessage() + "), trying another broker...");
                    try {
                        producer.close();
                    } catch (IOException ignored) {
                    }
                    producer = connectToAny(bootstrapServers);
                }
            }

            if (!sent) {
                System.out.println("Failed to send after " + attempts + " attempts. Try again.");
            }

            System.out.print("> ");
        }

        producer.close();
        System.out.println("Producer closed.");
    }

    private static ProducerClient connectToAny(List<String> bootstrapServers) throws IOException {
        IOException lastError = null;
        for (String server : bootstrapServers) {
            try {
                String[] parts = server.split(":");
                ProducerClient client = new ProducerClient(parts[0], Integer.parseInt(parts[1]));
                client.connect();
                return client;
            } catch (IOException e) {
                lastError = e;
                System.out.println("Could not connect to " + server + ", trying next...");
            }
        }
        throw new IOException("No brokers reachable from bootstrap list", lastError);
    }
}