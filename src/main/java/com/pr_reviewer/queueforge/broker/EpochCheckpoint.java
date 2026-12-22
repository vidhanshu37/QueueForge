package com.pr_reviewer.queueforge.broker;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

public class EpochCheckpoint {
    public static final int UNDEFINED_EPOCH = -1;
    public static final long UNDEFINED_OFFSET = -1;

    public static final class EpochEnd {
        public final int epoch;
        public final long endOffset;

        public EpochEnd(int epoch, long endOffset) {
            this.epoch = epoch;
            this.endOffset = endOffset;
        }

        public boolean isUndefined() {
            return epoch == UNDEFINED_EPOCH;
        }

        @Override
        public String toString() {
            return "(epoch=" + epoch + ", end=" + endOffset + ")";
        }
    }

    private final Path file;
    private final boolean loadedFromFile;
    private final List<long[]> entries = new ArrayList<>(); // {epoch(term), startOffset}

    public EpochCheckpoint(Path file) throws IOException {
        this.file = file;
        if (Files.exists(file)) {
            loadedFromFile = true;
            load();
        } else {
            loadedFromFile = false;
            entries.add(new long[]{0, 0});
        }
    }

    private void load() throws IOException {
        long prevEpoch = -1, prevStart = 0;
        for (String raw : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            String line = raw.trim();
            if (line.isEmpty()) continue;
            String[] p = line.split("\\s+");
            long epoch, start;
            try {
                if (p.length != 2) throw new NumberFormatException("expected 2 numbers");
                epoch = Long.parseLong(p[0]);
                start = Long.parseLong(p[1]);
            } catch (NumberFormatException e) {
                throw new IllegalStateException("Corrupt epoch checkpoint " + file + ": bad line '" + line + "'", e);
            }
            if (epoch < 0 || start < 0 || epoch <= prevEpoch || start < prevStart) {
                throw new IllegalStateException("Corrupt epoch checkpoint " + file + ": line '" + line
                        + "' breaks ordering (previous epoch=" + prevEpoch + ", start=" + prevStart + ")");
            }
            entries.add(new long[]{epoch, start});
            prevEpoch = epoch;
            prevStart = start;
        }
    }

    public synchronized void assign(int epoch, long startOffset) throws IOException {
        if (epoch < 0) throw new IllegalArgumentException("epoch must be >= 0: " + epoch);
        if (!entries.isEmpty()) {
            long[] last = entries.get(entries.size() - 1);
            if (epoch == last[0]) return;
            if (epoch < last[0]) {
                throw new IllegalStateException("epoch went backwards: " + epoch + " < " + last[0]);
            }
            if (startOffset < last[1]) {
                throw new IllegalStateException("startOffset went backwards: " + startOffset + " < " + last[1]);
            }
        }
        entries.add(new long[]{epoch, startOffset});
        try {
            persist();
        } catch (IOException e) {
            entries.remove(entries.size() - 1);
            throw e;
        }
    }

    // -1 for unknown
    public synchronized int epochForOffset(long offset) {
        for (int i = entries.size() - 1; i >= 0; i--) {
            if (entries.get(i)[1] <= offset) return (int) entries.get(i)[0];
        }
        return UNDEFINED_EPOCH;
    }

    public synchronized int latestEpoch() {
        return entries.isEmpty() ? UNDEFINED_EPOCH : (int) entries.get(entries.size() - 1)[0];
    }

    public synchronized EpochEnd endOffsetFor(int requested, long logEnd) {
        int idx = -1;
        for (int i = entries.size() - 1; i >= 0; i--) {
            if (entries.get(i)[0] <= requested) {
                idx = i;
                break;
            }
        }
        if (idx < 0) return new EpochEnd(UNDEFINED_EPOCH, UNDEFINED_OFFSET);
        long end = (idx == entries.size() - 1) ? logEnd : entries.get(idx + 1)[1];
        return new EpochEnd((int) entries.get(idx)[0], end);
    }

    public synchronized void truncateFrom(long endOffset) throws IOException {
        boolean changed = false;
        while (!entries.isEmpty() && entries.get(entries.size() - 1)[1] >= endOffset) {
            entries.remove(entries.size() - 1);
            changed = true;
        }
        if (changed) persist();
    }

    public synchronized void sanitizeAfterRecovery(long logEnd) throws IOException {
        if (loadedFromFile) truncateFrom(logEnd);
    }

    private void persist() throws IOException {
        File dir = file.toAbsolutePath().getParent().toFile();
        dir.mkdirs();
        File tmp = new File(dir, file.getFileName().toString() + ".tmp");
        StringBuilder sb = new StringBuilder();
        for (long[] e : entries) sb.append(e[0]).append(' ').append(e[1]).append('\n');
        try (FileOutputStream fos = new FileOutputStream(tmp)) {
            fos.write(sb.toString().getBytes(StandardCharsets.UTF_8));
            fos.getFD().sync();
        }
        Files.move(tmp.toPath(), file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

}
