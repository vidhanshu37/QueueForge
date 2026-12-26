package com.pr_reviewer.queueforge.protocol;

import java.io.*;

public class ReplicateRequest {
    public final String topic;
    public final int partition;
    public final long offset;
    public final byte[] value;
    public final int epoch;
    public final long producerId;   // 0 = record idempotent producer ka nahi
    public final long sequence;

    public ReplicateRequest(String topic, int partition, long offset, byte[] value, int epoch) {
        this(topic, partition, offset, value, epoch, 0L, 0L);
    }

    public ReplicateRequest(String topic, int partition, long offset, byte[] value, int epoch, long producerId, long sequence) {
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.value = value;
        this.epoch = epoch;
        this.producerId = producerId;
        this.sequence = sequence;
    }

    public byte[] encode() throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);

        byte[] topicBytes = topic.getBytes("UTF-8");
        out.writeInt(topicBytes.length);
        out.write(topicBytes);
        out.writeInt(partition);
        out.writeLong(offset);
        out.writeInt(epoch);
        out.writeInt(value.length);
        out.write(value);
        out.writeLong(producerId);
        out.writeLong(sequence);

        return baos.toByteArray();
    }

    public static ReplicateRequest decode(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));

        int topicLen = in.readInt();
        byte[] topicBytes = new byte[topicLen];
        in.readFully(topicBytes);
        String topic = new String(topicBytes, "UTF-8");

        int partition = in.readInt();
        long offset = in.readLong();
        int epoch = in.readInt();
        int valueLen = in.readInt();
        byte[] value = new byte[valueLen];
        in.readFully(value);
        long producerId = 0L, sequence = 0L;
        if (in.available() >= 16) {
            producerId = in.readLong();
            sequence = in.readLong();
        }
        return new ReplicateRequest(topic, partition, offset, value, epoch, producerId, sequence);
    }
}
