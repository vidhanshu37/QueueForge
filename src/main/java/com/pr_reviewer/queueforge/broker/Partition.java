package com.pr_reviewer.queueforge.broker;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;

public class Partition {

    private final String partitionDir;
    private final int maxMessagesPerSegment = 1000;
    private final int maxSegments = 5;
    private final int indexInterval = 100;

    private static final int INDEX_RECORD_SIZE = 16;

    private final TreeMap<Long, Integer> segmentMessageCounts = new TreeMap<>();
    private final Map<Long, FileChannel> logChannels = new HashMap<>();
    private final Map<Long, FileChannel> indexChannels = new HashMap<>();

    private long activeSegmentStartOffset;
    private FileChannel activeLogChannel;
    private FileChannel activeIndexChannel;
    private long activeWritePosition;
    private int messagesInActiveSegment;
    private long nextOffset = 0;
    private final EpochCheckpoint epochs;
    private final ProducerState producers;

    public Partition(String partitionDir) throws IOException {
        this.partitionDir = partitionDir;
        Files.createDirectories(Paths.get(partitionDir));
        this.epochs = new EpochCheckpoint(Paths.get(partitionDir, "epoch-checkpoint"));
        this.producers = new ProducerState(Paths.get(partitionDir, "producer-state"));

        if (loadMetadata()) {
            activeSegmentStartOffset = segmentMessageCounts.lastKey();
            activeLogChannel = openLogChannel(activeSegmentStartOffset);
            activeIndexChannel = openIndexChannel(activeSegmentStartOffset);

            recoverActiveSegment();

            System.out.println("Loaded partition from metadata: " + segmentMessageCounts.size() +
                    " segments, nextOffset=" + nextOffset);
        } else {
            startNewSegment(0);
            saveMetadata();
        }
        epochs.sanitizeAfterRecovery(nextOffset);
        producers.load(nextOffset, segmentMessageCounts.firstKey());
    }

    private void recoverActiveSegment() throws IOException {
        long fileSize = activeLogChannel.size();
        long position = 0;
        int count = 0;
        ByteBuffer lenBuf = ByteBuffer.allocate(4);

        while (position + 4 <= fileSize) {
            lenBuf.clear();
            activeLogChannel.position(position);
            activeLogChannel.read(lenBuf);
            lenBuf.flip();
            int length = lenBuf.getInt();
            if (length < 0 || position + 4 + length > fileSize) break;
            position += 4 + length;
            count++;
        }

        if (position < fileSize) {
            System.out.println("Truncating incomplete tail: " + (fileSize - position) + " bytes");
            activeLogChannel.truncate(position);
        }

        activeWritePosition = position;
        messagesInActiveSegment = count;
        nextOffset = activeSegmentStartOffset + count;
        segmentMessageCounts.put(activeSegmentStartOffset, count);

        trimIndex(activeIndexChannel, nextOffset);
    }

    private void trimIndex(FileChannel indexChannel, long validNextOffset) throws IOException {
        long entries = indexChannel.size() / INDEX_RECORD_SIZE;
        ByteBuffer buf = ByteBuffer.allocate(INDEX_RECORD_SIZE);
        while (entries > 0) {
            buf.clear();
            indexChannel.position((entries - 1) * INDEX_RECORD_SIZE);
            indexChannel.read(buf);
            buf.flip();
            if (buf.getLong() < validNextOffset) break;
            entries--;
        }
        indexChannel.truncate(entries * INDEX_RECORD_SIZE);
    }

    private Path metadataPath() {
        return Paths.get(partitionDir, "metadata.json");
    }

    private boolean loadMetadata() {
        Path path = metadataPath();
        if (!Files.exists(path)) return false;
        try {
            String content = new String(Files.readAllBytes(path), "UTF-8");
            if (content.isBlank()) return false;
            for (String entry : content.trim().split(",")) {
                String[] parts = entry.split(":");
                segmentMessageCounts.put(Long.parseLong(parts[0]), Integer.parseInt(parts[1]));
            }
            return !segmentMessageCounts.isEmpty();
        } catch (Exception e) {
            System.out.println("Metadata corrupt/unreadable, starting fresh: " + e.getMessage());
            segmentMessageCounts.clear();
            return false;
        }
    }


    private void saveMetadata() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<Long, Integer> e : segmentMessageCounts.entrySet()) {
            if (sb.length() > 0) sb.append(",");
            sb.append(e.getKey()).append(":").append(e.getValue());
        }
        Path tempFile = Paths.get(partitionDir, "metadata.tmp");
        Files.write(tempFile, sb.toString().getBytes("UTF-8"));
        Files.move(tempFile, metadataPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private String logPath(long startOffset) {
        return partitionDir + "/segment-" + startOffset + ".log";
    }

    private String indexPath(long startOffset) {
        return partitionDir + "/segment-" + startOffset + ".index";
    }

    private FileChannel openLogChannel(long startOffset) throws IOException {
        return logChannels.computeIfAbsent(startOffset, s -> {
            try {
                return FileChannel.open(Paths.get(logPath(s)),
                        StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
            } catch (IOException e) { throw new RuntimeException(e); }
        });
    }

    private FileChannel openIndexChannel(long startOffset) throws IOException {
        return indexChannels.computeIfAbsent(startOffset, s -> {
            try {
                return FileChannel.open(Paths.get(indexPath(s)),
                        StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
            } catch (IOException e) { throw new RuntimeException(e); }
        });
    }

    private void startNewSegment(long startOffset) throws IOException {
        activeLogChannel = openLogChannel(startOffset);
        activeIndexChannel = openIndexChannel(startOffset);
        segmentMessageCounts.put(startOffset, 0);

        activeSegmentStartOffset = startOffset;
        activeWritePosition = 0;
        messagesInActiveSegment = 0;
    }

    private void appendIndexEntry(FileChannel indexChannel, long offset, long position) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(INDEX_RECORD_SIZE);
        buf.putLong(offset);
        buf.putLong(position);
        buf.flip();
        indexChannel.position(indexChannel.size());
        indexChannel.write(buf);
    }

    private long[] binarySearchFloor(FileChannel indexChannel, long targetOffset) throws IOException {
        long numEntries = indexChannel.size() / INDEX_RECORD_SIZE;
        if (numEntries == 0) return null;

        long lo = 0, hi = numEntries - 1;
        long[] result = null;
        ByteBuffer buf = ByteBuffer.allocate(INDEX_RECORD_SIZE);

        while (lo <= hi) {
            long mid = (lo + hi) / 2;
            buf.clear();
            indexChannel.position(mid * INDEX_RECORD_SIZE);
            indexChannel.read(buf);
            buf.flip();
            long entryOffset = buf.getLong();
            long entryPosition = buf.getLong();

            if (entryOffset <= targetOffset) {
                result = new long[]{entryOffset, entryPosition};
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return result;
    }

    public synchronized long append(byte[] value) throws IOException {
        if (messagesInActiveSegment >= maxMessagesPerSegment) {
            startNewSegment(nextOffset);
            enforceRetention();
        }

        long offset = nextOffset;
        long position = activeWritePosition;

        ByteBuffer buffer = ByteBuffer.allocate(4 + value.length);
        buffer.putInt(value.length);
        buffer.put(value);
        buffer.flip();

        activeLogChannel.position(position);
        activeLogChannel.write(buffer);

        long relativeCount = offset - activeSegmentStartOffset;
        if (relativeCount % indexInterval == 0) {
            appendIndexEntry(activeIndexChannel, offset, position);
        }

        activeWritePosition += 4 + value.length;
        messagesInActiveSegment++;
        nextOffset++;

        segmentMessageCounts.put(activeSegmentStartOffset, messagesInActiveSegment);
//        saveMetadata();

        return offset;
    }

    public synchronized byte[] read(long targetOffset) throws IOException {
        if (targetOffset < 0 || targetOffset >= nextOffset) {
            return null;
        }

        Long segStart = segmentMessageCounts.floorKey(targetOffset);
        if (segStart == null) return null;

        FileChannel logChannel = openLogChannel(segStart);
        FileChannel indexChannel = openIndexChannel(segStart);

        long[] floorEntry = binarySearchFloor(indexChannel, targetOffset);

        long scanOffset;
        long scanPosition;
        if (floorEntry == null) {
            scanOffset = segStart;
            scanPosition = 0;
        } else {
            scanOffset = floorEntry[0];
            scanPosition = floorEntry[1];
        }

        ByteBuffer lengthBuf = ByteBuffer.allocate(4);
        while (scanOffset < targetOffset) {
            logChannel.position(scanPosition);
            lengthBuf.clear();
            logChannel.read(lengthBuf);
            lengthBuf.flip();
            int length = lengthBuf.getInt();

            scanPosition += 4 + length;
            scanOffset++;
        }

        logChannel.position(scanPosition);
        lengthBuf.clear();
        logChannel.read(lengthBuf);
        lengthBuf.flip();
        int length = lengthBuf.getInt();

        ByteBuffer valueBuf = ByteBuffer.allocate(length);
        logChannel.read(valueBuf);
        valueBuf.flip();

        byte[] value = new byte[length];
        valueBuf.get(value);
        return value;
    }

    private void enforceRetention() throws IOException {
        while (segmentMessageCounts.size() > maxSegments) {
            long oldestStart = segmentMessageCounts.firstKey();

            FileChannel logCh = logChannels.remove(oldestStart);
            if (logCh != null) logCh.close();
            FileChannel idxCh = indexChannels.remove(oldestStart);
            if (idxCh != null) idxCh.close();

            Files.deleteIfExists(Paths.get(logPath(oldestStart)));
            Files.deleteIfExists(Paths.get(indexPath(oldestStart)));
            segmentMessageCounts.remove(oldestStart);

            System.out.println("Deleted old segment starting at offset " + oldestStart);
        }
        producers.dropBefore(segmentMessageCounts.firstKey());
        saveMetadata();
    }

    public synchronized void appendAt(long offset, byte[] value) throws IOException {
        if (offset != nextOffset) {
            throw new IllegalStateException(
                    "Offset mismatch! Expected " + nextOffset + " but got " + offset +
                            " - follower aur leader ka state out of sync ho gaya"
            );
        }

        if (messagesInActiveSegment >= maxMessagesPerSegment) {
            startNewSegment(nextOffset);
            enforceRetention();
        }

        long position = activeWritePosition;

        ByteBuffer buffer = ByteBuffer.allocate(4 + value.length);
        buffer.putInt(value.length);
        buffer.put(value);
        buffer.flip();

        activeLogChannel.position(position);
        activeLogChannel.write(buffer);

        long relativeCount = offset - activeSegmentStartOffset;
        if (relativeCount % indexInterval == 0) {
            appendIndexEntry(activeIndexChannel, offset, position);
        }

        activeWritePosition += 4 + value.length;
        messagesInActiveSegment++;
        nextOffset++;

        segmentMessageCounts.put(activeSegmentStartOffset, messagesInActiveSegment);
//        saveMetadata();
    }

    public synchronized long truncateTo(long newEnd) throws IOException {
        if (newEnd >= nextOffset) return 0;
        if (newEnd < segmentMessageCounts.firstKey()) {
            throw new IllegalStateException("truncateTo(" + newEnd + ") is before earliest offset "
                    + segmentMessageCounts.firstKey() + " - needs full re-sync");
        }
        long removed = nextOffset - newEnd;
        long keepStart = segmentMessageCounts.floorKey(newEnd);
        long position = positionOf(keepStart, newEnd);

        List<Long> later = new ArrayList<>(segmentMessageCounts.tailMap(keepStart, false).descendingKeySet());
        for (long s : later) {
            FileChannel lc = logChannels.remove(s);
            if (lc != null) lc.close();
            FileChannel ic = indexChannels.remove(s);
            if (ic != null) ic.close();
            Files.deleteIfExists(Paths.get(logPath(s)));
            Files.deleteIfExists(Paths.get(indexPath(s)));
            segmentMessageCounts.remove(s);
        }

        segmentMessageCounts.put(keepStart, (int) (newEnd - keepStart));
        saveMetadata();                                         // (2)

        FileChannel log = openLogChannel(keepStart);            // (3)
        log.truncate(position);
        log.force(true);
        FileChannel idx = openIndexChannel(keepStart);
        trimIndex(idx, newEnd);
        idx.force(true);

        activeSegmentStartOffset = keepStart;
        activeLogChannel = log;
        activeIndexChannel = idx;
        activeWritePosition = position;
        messagesInActiveSegment = (int) (newEnd - keepStart);
        nextOffset = newEnd;
        epochs.truncateFrom(newEnd);
        producers.truncateFrom(newEnd);
        System.out.println("[PARTITION] truncated " + partitionDir + " to " + newEnd + " (removed " + removed + " records)");
        return removed;
    }

    // segStart wale segment ke andar offset 'target' wale record ki byte position (sparse index + scan)
    private long positionOf(long segStart, long target) throws IOException {
        FileChannel log = openLogChannel(segStart);
        FileChannel idx = openIndexChannel(segStart);
        long[] floor = binarySearchFloor(idx, target);
        long scanOffset = (floor == null) ? segStart : floor[0];
        long pos = (floor == null) ? 0 : floor[1];
        ByteBuffer lenBuf = ByteBuffer.allocate(4);
        while (scanOffset < target) {
            lenBuf.clear();
            log.read(lenBuf, pos);
            lenBuf.flip();
            pos += 4 + lenBuf.getInt();
            scanOffset++;
        }
        return pos;
    }

    // leader: for new append
    public synchronized long append(byte[] value, int epoch) throws IOException {
        epochs.assign(epoch, nextOffset);
        return append(value);
    }

    // follower: epoch sent by leader and append at that epoch's offset
    public synchronized void appendAt(long offset, byte[] value, int epoch) throws IOException {
        if (offset != nextOffset) {
            throw new IllegalStateException(
                    "Offset mismatch! Expected " + nextOffset + " but got " + offset +
                            " - follower aur leader ka state out of sync ho gaya"
            );
        }
        epochs.assign(epoch, offset);
        appendAt(offset, value);
    }

    // leader: idempotent append. Returns {offset, 1 = duplicate (dobara nahi likha) / 0 = naya record}.
    // Sidecar entry PEHLE, record BAAD me: beech me crash ho to startup par ghost entry hat jaati hai.
    public synchronized long[] append(byte[] value, int epoch, long pid, long seq) throws IOException {
        long dup = producers.findDuplicate(pid, seq);
        if (dup >= 0) return new long[]{dup, 1};
        long offset = nextOffset;
        producers.record(offset, pid, seq);
        try {
            append(value, epoch);
        } catch (IOException | RuntimeException e) {
            producers.truncateFrom(offset);      // record nahi likha gaya, to entry bhi nahi rehni chahiye
            throw e;
        }
        return new long[]{offset, 0};
    }

    // follower: leader ke bheje pid/seq ke saath record, taaki ye node leader bane to dedupe kar sake.
    public synchronized void appendAt(long offset, byte[] value, int epoch, long pid, long seq) throws IOException {
        if (offset != nextOffset) {
            throw new IllegalStateException(
                    "Offset mismatch! Expected " + nextOffset + " but got " + offset +
                            " - follower aur leader ka state out of sync ho gaya"
            );
        }
        producers.record(offset, pid, seq);
        try {
            appendAt(offset, value, epoch);
        } catch (IOException | RuntimeException e) {
            producers.truncateFrom(offset);
            throw e;
        }
    }

    // offset par kis idempotent producer ka record hai: {pid, seq} ya null (replication/catch-up ke liye)
    public synchronized long[] producerOf(long offset) {
        return producers.producerOf(offset);
    }

    public synchronized int epochForOffset(long offset) {
        return epochs.epochForOffset(offset);
    }

    public synchronized int latestEpoch() {
        return epochs.latestEpoch();
    }

    public synchronized EpochCheckpoint.EpochEnd endOffsetForEpoch(int requestedEpoch) {
        return epochs.endOffsetFor(requestedEpoch, nextOffset);
    }

    public synchronized long size() {
        return nextOffset;
    }

    public synchronized long earliestOffset() {
        return segmentMessageCounts.firstKey();
    }

    public synchronized List<byte[]> readBatch(long fromOffset, int maxMessages) throws IOException {
        List<byte[]> out = new ArrayList<>();
        long offset = fromOffset;

        while (out.size() < maxMessages && offset >= 0 && offset < nextOffset) {
            Long segStart = segmentMessageCounts.floorKey(offset);
            if (segStart == null) break;

            FileChannel logCh = openLogChannel(segStart);
            FileChannel idxCh = openIndexChannel(segStart);
            long[] floor = binarySearchFloor(idxCh, offset);
            long scanOffset = (floor == null) ? segStart : floor[0];
            long pos = (floor == null) ? 0 : floor[1];
            long segEnd = segStart + segmentMessageCounts.get(segStart);

            ByteBuffer lenBuf = ByteBuffer.allocate(4);
            while (scanOffset < segEnd && out.size() < maxMessages) {
                lenBuf.clear();
                logCh.read(lenBuf, pos);
                lenBuf.flip();
                int len = lenBuf.getInt();

                if (scanOffset >= offset) {
                    ByteBuffer valBuf = ByteBuffer.allocate(len);
                    logCh.read(valBuf, pos + 4);
                    out.add(valBuf.array());
                }
                pos += 4 + len;
                scanOffset++;
            }

            if (scanOffset <= offset) break;
            offset = scanOffset;

        }
        return out;
    }

    public synchronized void close() throws IOException {
        for (FileChannel ch : logChannels.values()) {
            ch.force(true);
            ch.close();
        }

        for (FileChannel ch : indexChannels.values()) {
            ch.force(true);
            ch.close();
        }

        logChannels.clear();
        indexChannels.clear();
        producers.close();
    }
}