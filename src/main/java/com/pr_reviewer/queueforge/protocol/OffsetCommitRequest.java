package com.pr_reviewer.queueforge.protocol;

import java.io.*;

public class OffsetCommitRequest {
    public final String groupId;
    public final String topic;
    public final int partition;
    public final long offset; // offset that to be going to read
    public final String consumerId;

    public OffsetCommitRequest(String groupId, String topic, int partition, long offset) {
        this(groupId, topic, partition, offset, "");
    }

    public OffsetCommitRequest(String groupId, String topic, int partition, long offset, String consumerId) {
        this.groupId = groupId;
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.consumerId = consumerId;
    }

    public String mapKey() { return groupId + "|" + topic + "|" + partition; }

    public byte[] encodeWire() throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.write(encode());
        byte[] c = consumerId.getBytes("UTF-8");
        out.writeInt(c.length);
        out.write(c);
        return baos.toByteArray();
    }

    public static OffsetCommitRequest decodeWire(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        byte[] g = new byte[in.readInt()];  in.readFully(g);
        byte[] t = new byte[in.readInt()];  in.readFully(t);
        int partition = in.readInt();
        long offset = in.readLong();
        byte[] c = new byte[in.readInt()];  in.readFully(c);
        return new OffsetCommitRequest(new String(g, "UTF-8"), new String(t, "UTF-8"),
                partition, offset, new String(c, "UTF-8"));
    }

    public byte[] encode() throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        byte[] g = groupId.getBytes("UTF-8");
        out.writeInt(g.length);
        out.write(g);
        byte[] t = topic.getBytes("UTF-8");
        out.writeInt(t.length);
        out.write(t);
        out.writeInt(partition);
        out.writeLong(offset);
        return baos.toByteArray();
    }

    public static OffsetCommitRequest decode(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        byte[] g = new byte[in.readInt()];
        in.readFully(g);
        byte[] t = new byte[in.readInt()];
        in.readFully(t);
        int partition = in.readInt();
        long offset = in.readLong();
        return new OffsetCommitRequest(new String(g, "UTF-8"), new String(t, "UTF-8"), partition, offset);
    }



}
