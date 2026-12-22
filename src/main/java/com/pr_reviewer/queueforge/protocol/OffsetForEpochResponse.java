package com.pr_reviewer.queueforge.protocol;

import java.io.*;

public class OffsetForEpochResponse {
    public static final byte ERR_NONE = 0;
    public static final byte ERR_NOT_LEADER = 1;
    public static final byte ERR_UNKNOWN_PARTITION = 2;

    public final byte errorCode;
    public final int epoch;
    public final long endOffset;

    public OffsetForEpochResponse(byte errorCode, int epoch, long endOffset) {
        this.errorCode = errorCode; this.epoch = epoch; this.endOffset = endOffset;
    }

    public byte[] encode() throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeByte(errorCode);
        out.writeInt(epoch);
        out.writeLong(endOffset);
        return baos.toByteArray();
    }

    public static OffsetForEpochResponse decode(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        byte err = in.readByte();
        int epoch = in.readInt();
        long end = in.readLong();
        return new OffsetForEpochResponse(err, epoch, end);
    }
}
