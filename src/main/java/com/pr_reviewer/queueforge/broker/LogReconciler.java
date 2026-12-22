package com.pr_reviewer.queueforge.broker;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;

public class LogReconciler {
    private LogReconciler() {}

    public static long truncationTarget(EpochCheckpoint.EpochEnd leader, EpochCheckpoint.EpochEnd mine, long myEnd) {
        return Math.min(Math.min(leader.endOffset, mine.endOffset), myEnd);
    }

    public static boolean candidateUpToDate(int candEpoch, long candEnd, int myEpoch, long myEnd) {
        if (candEpoch != myEpoch) return candEpoch > myEpoch;
        return candEnd >= myEnd;
    }

    public static File saveOrphans(String partitionDir, Partition p, long from, long to) throws IOException {
        File f = new File(partitionDir, "orphan-" + p.epochForOffset(from) + "-" + from + ".log");
        long cursor = from;
        try (FileOutputStream fos = new FileOutputStream(f, false)) {
            while (cursor < to) {
                List<byte[]> batch = p.readBatch(cursor, 500);
                if (batch.isEmpty()) throw new IOException("orphan save: offset " + cursor + " padh nahi paya");
                for (byte[] v : batch) {
                    if (cursor >= to) break;
                    fos.write(ByteBuffer.allocate(4).putInt(v.length).array());
                    fos.write(v);
                    cursor++;
                }
            }
            fos.getFD().sync();
        }
        return f;
    }
}
