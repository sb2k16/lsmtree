package com.lsmtree.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Implements the Raft log with persistence and indexing.
 * Handles log entries, snapshots, and log compaction.
 */
public class RaftLog {
    
    private static final Logger logger = LoggerFactory.getLogger(RaftLog.class);
    
    private final String logFile;
    private final ReentrantReadWriteLock lock;
    private final AtomicLong lastLogIndex;
    private final AtomicLong lastLogTerm;
    private final AtomicLong commitIndex;
    private final AtomicLong lastApplied;
    
    private final List<LogEntry> logEntries;
    private volatile long snapshotIndex;
    private volatile long snapshotTerm;

    public RaftLog(String nodeId) {
        this.logFile = "./data/raft-log-" + nodeId + ".dat";
        this.lock = new ReentrantReadWriteLock();
        this.lastLogIndex = new AtomicLong(0);
        this.lastLogTerm = new AtomicLong(0);
        this.commitIndex = new AtomicLong(0);
        this.lastApplied = new AtomicLong(0);
        this.logEntries = new ArrayList<>();
        this.snapshotIndex = 0;
        this.snapshotTerm = 0;
        
        // Create data directory if it doesn't exist
        new File("./data").mkdirs();
        
        // Load existing log if available
        loadLog();
    }

    /**
     * Appends a new log entry.
     */
    public long appendEntry(LogEntry entry, long term) {
        lock.writeLock().lock();
        try {
            long index = lastLogIndex.incrementAndGet();
            entry.setIndex(index);
            entry.setTerm(term);
            
            logEntries.add(entry);
            lastLogTerm.set(entry.getTerm());
            
            // Persist to disk
            persistLog();
            
            logger.debug("Appended log entry at index {}: {}", index, entry);
            return index;
            
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Gets a log entry by index.
     */
    public LogEntry getEntry(long index) {
        lock.readLock().lock();
        try {
            if (index <= 0 || index > lastLogIndex.get()) {
                return null;
            }
            
            int arrayIndex = (int) (index - 1);
            if (arrayIndex < logEntries.size()) {
                return logEntries.get(arrayIndex);
            }
            
            return null;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Gets the last log index.
     */
    public long getLastLogIndex() {
        return lastLogIndex.get();
    }

    /**
     * Gets the last log term.
     */
    public long getLastLogTerm() {
        return lastLogTerm.get();
    }

    /**
     * Gets the commit index.
     */
    public long getCommitIndex() {
        return commitIndex.get();
    }

    /**
     * Sets the commit index.
     */
    public void setCommitIndex(long index) {
        lock.writeLock().lock();
        try {
            if (index > commitIndex.get()) {
                commitIndex.set(index);
                applyCommittedEntries();
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Applies committed entries to the state machine.
     */
    private void applyCommittedEntries() {
        long lastApplied = this.lastApplied.get();
        long commitIndex = this.commitIndex.get();
        
        for (long i = lastApplied + 1; i <= commitIndex; i++) {
            LogEntry entry = getEntry(i);
            if (entry != null) {
                applyEntry(entry);
                this.lastApplied.incrementAndGet();
            }
        }
    }

    /**
     * Applies a log entry to the state machine.
     */
    private void applyEntry(LogEntry entry) {
        // This would be implemented to apply the entry to the actual state machine
        logger.debug("Applying log entry {} to state machine: {}", entry.getIndex(), entry);
        
        // For now, we'll just log the application
        // In a real implementation, this would update the actual data store
    }

    /**
     * Creates a snapshot of the log up to the given index.
     */
    public void createSnapshot(long index) {
        lock.writeLock().lock();
        try {
            if (index <= snapshotIndex) {
                return;
            }
            
            // Create snapshot file
            String snapshotFile = logFile.replace(".dat", "-snapshot-" + index + ".dat");
            try (ObjectOutputStream out = new ObjectOutputStream(new FileOutputStream(snapshotFile))) {
                // Write snapshot metadata
                out.writeLong(index);
                out.writeLong(getEntry(index).getTerm());
                
                // Write state machine snapshot
                writeStateMachineSnapshot(out);
                
                // Update snapshot metadata
                snapshotIndex = index;
                snapshotTerm = getEntry(index).getTerm();
                
                // Compact log by removing entries up to snapshot index
                compactLog(index);
                
                logger.info("Created snapshot at index {}", index);
            }
        } catch (IOException e) {
            logger.error("Failed to create snapshot at index {}", index, e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Writes the state machine snapshot to the output stream.
     */
    private void writeStateMachineSnapshot(ObjectOutputStream out) throws IOException {
        // This would serialize the current state machine state
        // For now, we'll write a placeholder
        out.writeObject("STATE_MACHINE_SNAPSHOT_PLACEHOLDER");
    }

    /**
     * Compacts the log by removing entries up to the given index.
     */
    private void compactLog(long index) {
        // Remove log entries up to the snapshot index
        while (!logEntries.isEmpty() && logEntries.get(0).getIndex() <= index) {
            logEntries.remove(0);
        }
        
        // Persist the compacted log
        persistLog();
    }

    /**
     * Persists the log to disk.
     */
    private void persistLog() {
        try (ObjectOutputStream out = new ObjectOutputStream(new FileOutputStream(logFile))) {
            out.writeObject(logEntries);
            out.writeLong(lastLogIndex.get());
            out.writeLong(lastLogTerm.get());
            out.writeLong(commitIndex.get());
            out.writeLong(snapshotIndex);
            out.writeLong(snapshotTerm);
        } catch (IOException e) {
            logger.error("Failed to persist log", e);
        }
    }

    /**
     * Loads the log from disk.
     */
    @SuppressWarnings("unchecked")
    private void loadLog() {
        File file = new File(logFile);
        if (!file.exists()) {
            logger.info("No existing log file found, starting with empty log");
            return;
        }
        
        try (ObjectInputStream in = new ObjectInputStream(new FileInputStream(file))) {
            logEntries.clear();
            logEntries.addAll((List<LogEntry>) in.readObject());
            
            lastLogIndex.set(in.readLong());
            lastLogTerm.set(in.readLong());
            commitIndex.set(in.readLong());
            snapshotIndex = in.readLong();
            snapshotTerm = in.readLong();
            
            logger.info("Loaded log with {} entries, last index: {}", 
                      logEntries.size(), lastLogIndex.get());
        } catch (IOException | ClassNotFoundException e) {
            logger.warn("Failed to load existing log, starting fresh", e);
        }
    }

    /**
     * Represents a log entry in the Raft log.
     */
    public static class LogEntry implements Serializable {
        private static final long serialVersionUID = 1L;
        
        private long index;
        private long term;
        private String command;
        private byte[] data;

        public LogEntry(String command, byte[] data) {
            this.command = command;
            this.data = data;
        }

        // Getters and Setters
        public long getIndex() { return index; }
        public void setIndex(long index) { this.index = index; }
        public long getTerm() { return term; }
        public void setTerm(long term) { this.term = term; }
        public String getCommand() { return command; }
        public void setCommand(String command) { this.command = command; }
        public byte[] getData() { return data; }
        public void setData(byte[] data) { this.data = data; }

        @Override
        public String toString() {
            return String.format("LogEntry{index=%d, term=%d, command='%s'}", 
                               index, term, command);
        }
    }
} 