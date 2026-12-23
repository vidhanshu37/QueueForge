package com.pr_reviewer.queueforge.protocol;

import java.io.*;

public class ListOffsetsResponse {
    public static final byte ERR_NONE = 0;
    public static final byte ERR_UNKNOWN_PARTITION = 2;
    public static final byte ERR_NOT_LEADER = 3;

    public final byte errorCode;
    public final int numPartitions;
    public final long earliestOffset;
    public final long latestOffset;
    public final String leaderHint;

    public ListOffsetsResponse(byte errorCode, int numPartitions, long earliestOffset, long latestOffset) {
        this(errorCode, numPartitions, earliestOffset, latestOffset, null);
    }

    public ListOffsetsResponse(byte errorCode, int numPartitions, long earliestOffset, long latestOffset, String leaderHint) {
        this.leaderHint = leaderHint;
        this.errorCode = errorCode;
        this.numPartitions = numPartitions;
        this.earliestOffset = earliestOffset;
        this.latestOffset = latestOffset;
    }

    public byte[] encode() throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(errorCode);
        out.writeInt(numPartitions);
        out.writeLong(earliestOffset);
        out.writeLong(latestOffset);
        byte[] hint = leaderHint == null ? new byte[0] : leaderHint.getBytes("UTF-8");
        out.writeInt(hint.length);
        out.write(hint);
        return baos.toByteArray();
    }

    public static ListOffsetsResponse decode(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        byte errorCode = in.readByte();
        int numPartitions = in.readInt();
        long earliest = in.readLong();
        long latest = in.readLong();
        int hintLen = in.readInt();
        byte[] hintBytes = new byte[hintLen];
        in.readFully(hintBytes);
        String hint = hintLen == 0 ? null : new String(hintBytes, "UTF-8");
        return new ListOffsetsResponse(errorCode, numPartitions, earliest, latest, hint);
    }
}