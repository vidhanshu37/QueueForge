package com.pr_reviewer.queueforge.broker;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;

public class ProducerState {

    public static final int WINDOW = 5;
    private static final int ENTRY = 24; // [8B offset][8B pid][8B seq]

    private final Path file;
    private FileChannel channel;

    private long[] offsets = new long[64];
    private long[] pids = new long[64];
    private long[] seqs = new long[64];
    private int count = 0;

    private final Map<Long, ArrayDeque<long[]>> recent = new HashMap<>();   // pid -> [(seq, offset)]

    public ProducerState(Path file) throws IOException {
        this.file = file;
    }

    // Startup: read file, remove ghost entry (which are grater than logEnd) entries
    public void load(long logEnd, long earliest) throws IOException {
        count = 0;
        recent.clear();
        if (Files.exists(file)) {
            ByteBuffer b = ByteBuffer.wrap(Files.readAllBytes(file));
            long prev = -1;
            while (b.remaining() >= ENTRY) {
                long off = b.getLong(), pid = b.getLong(), seq = b.getLong();
                if (off >= logEnd || off <= prev) break;
                prev = off;
                if (off >= earliest) add(off, pid, seq);
            }
        }
        rewrite();
    }

    private void add(long off, long pid, long seq) {
        if (count == offsets.length) {
            offsets = Arrays.copyOf(offsets, count * 2);
            pids = Arrays.copyOf(pids, count * 2);
            seqs = Arrays.copyOf(seqs, count * 2);
        }
        offsets[count] = off;
        pids[count] = pid;
        seqs[count] = seq;
        count++;
        ArrayDeque<long[]> w = recent.computeIfAbsent(pid, k -> new ArrayDeque<>());
        w.addLast(new long[]{seq, off});
        while (w.size() > WINDOW) w.removeFirst();
    }


    public long findDuplicate(long pid, long seq) {
        if (pid == 0) return -1;
        ArrayDeque<long[]> w = recent.get(pid);
        if (w == null) return -1;
        for (long[] e : w) if (e[0] == seq) return e[1];
        return -1;
    }


    public void record(long offset, long pid, long seq) throws IOException {
        if (pid == 0) return;
        if (channel == null) channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        ByteBuffer b = ByteBuffer.allocate(ENTRY);
        b.putLong(offset).putLong(pid).putLong(seq).flip();
        channel.write(b, channel.size());
        add(offset, pid, seq);
    }


    public long[] producerOf(long offset) {
        int i = Arrays.binarySearch(offsets, 0, count, offset);
        return i < 0 ? null : new long[]{pids[i], seqs[i]};
    }


    public void truncateFrom(long newEnd) throws IOException {
        int keep = count;
        while (keep > 0 && offsets[keep - 1] >= newEnd) keep--;
        if (keep == count) return;
        long[] o = Arrays.copyOf(offsets, keep), p = Arrays.copyOf(pids, keep), s = Arrays.copyOf(seqs, keep);
        count = 0;
        recent.clear();
        for (int i = 0; i < keep; i++) add(o[i], p[i], s[i]);
        rewrite();
    }


    public void dropBefore(long earliest) throws IOException {
        int first = 0;
        while (first < count && offsets[first] < earliest) first++;
        if (first == 0) return;
        long[] o = Arrays.copyOfRange(offsets, first, count);
        long[] p = Arrays.copyOfRange(pids, first, count);
        long[] s = Arrays.copyOfRange(seqs, first, count);
        count = 0;
        recent.clear();
        for (int i = 0; i < o.length; i++) add(o[i], p[i], s[i]);
        rewrite();
    }


    private void rewrite() throws IOException {
        if (channel != null) {
            channel.close();
            channel = null;
        }
        if (count == 0 && !Files.exists(file)) return;
        ByteBuffer b = ByteBuffer.allocate(count * ENTRY);
        for (int i = 0; i < count; i++) b.putLong(offsets[i]).putLong(pids[i]).putLong(seqs[i]);
        b.flip();
        Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ch.write(b);
            ch.force(true);
        }
        Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    public void close() throws IOException {
        if (channel != null) {
            channel.force(true);
            channel.close();
            channel = null;
        }
    }
}