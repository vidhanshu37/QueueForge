package com.pr_reviewer.queueforge.broker;

import java.util.Collection;

public final class HighWatermark {
    private HighWatermark() {}

    public static long compute(long leaderEnd, Collection<Long> ackedOffsets) {
        long hw = leaderEnd;
        for (long acked : ackedOffsets) {
            long next = Math.max(acked, -1L) + 1;
            if (next < hw) hw = next;
        }
        return hw;
    }
}