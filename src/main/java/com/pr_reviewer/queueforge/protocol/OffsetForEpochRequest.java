package com.pr_reviewer.queueforge.protocol;

import java.io.*;

public class OffsetForEpochRequest {
    public final String topic;
    public final int partition;
    public final int epoch;

    public OffsetForEpochRequest(String topic, int partition, int epoch) {
        this.topic = topic; this.partition = partition; this.epoch = epoch;
    }

    public byte[] encode() throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        byte[] t = topic.getBytes("UTF-8");
        out.writeInt(t.length); out.write(t);
        out.writeInt(partition);
        out.writeInt(epoch);
        return baos.toByteArray();
    }

    public static OffsetForEpochRequest decode(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        byte[] t = new byte[in.readInt()]; in.readFully(t);
        int partition = in.readInt();
        int epoch = in.readInt();
        return new OffsetForEpochRequest(new String(t, "UTF-8"), partition, epoch);
    }
}
