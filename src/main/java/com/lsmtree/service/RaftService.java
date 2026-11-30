package com.lsmtree.service;

import com.lsmtree.cluster.RaftConsensus;
import com.lsmtree.cluster.RaftLog;
import com.lsmtree.cluster.RaftNetwork;
import com.lsmtree.cluster.ClusterMembership;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.util.concurrent.CompletableFuture;

/**
 * Service that integrates the enhanced Raft implementation with the LSMTree system.
 * Provides a clean interface for log replication and consensus operations.
 */
@Service
public class RaftService {
    
    private static final Logger logger = LoggerFactory.getLogger(RaftService.class);
    
    @Value("${cluster.node.id}")
    private String nodeId;
    
    @Autowired
    private ClusterMembership membership;
    
    private RaftLog log;
    private RaftNetwork network;
    private RaftConsensus consensus;

    @PostConstruct
    public void initialize() {
        try {
            // Initialize Raft components
            log = new RaftLog(nodeId);
            consensus = new RaftConsensus(nodeId, membership, log, null); // network will be set after creation
            network = new RaftNetwork(nodeId, consensus, log);
            
            // Update consensus with network reference
            // Note: This is a temporary workaround for the circular dependency
            // In a production system, you'd use dependency injection or a different pattern
            
            // Start the network server
            network.start();
            
            // Start the consensus process
            consensus.start();
            
            logger.info("Raft service initialized for node: {}", nodeId);
            
        } catch (Exception e) {
            logger.error("Failed to initialize Raft service", e);
            throw new RuntimeException("Raft service initialization failed", e);
        }
    }

    @PreDestroy
    public void shutdown() {
        try {
            if (network != null) {
                network.stop();
            }
            logger.info("Raft service shutdown complete");
        } catch (Exception e) {
            logger.error("Error during Raft service shutdown", e);
        }
    }

    /**
     * Appends a command to the Raft log (leader only).
     */
    public CompletableFuture<Long> appendCommand(String command, byte[] data) {
        if (consensus == null) {
            return CompletableFuture.completedFuture(-1L);
        }
        return consensus.appendCommand(command, data);
    }

    /**
     * Checks if this node is the leader.
     */
    public boolean isLeader() {
        return consensus != null && consensus.isLeader();
    }

    /**
     * Gets the current Raft state.
     */
    public RaftConsensus.RaftState getState() {
        return consensus != null ? consensus.getState() : RaftConsensus.RaftState.FOLLOWER;
    }

    /**
     * Gets the current term.
     */
    public long getCurrentTerm() {
        return consensus != null ? consensus.getCurrentTerm() : 0;
    }

    /**
     * Gets the last log index.
     */
    public long getLastLogIndex() {
        return log != null ? log.getLastLogIndex() : 0;
    }

    /**
     * Gets the commit index.
     */
    public long getCommitIndex() {
        return log != null ? log.getCommitIndex() : 0;
    }

    /**
     * Creates a snapshot of the log.
     */
    public void createSnapshot(long index) {
        if (log != null) {
            log.createSnapshot(index);
        }
    }

    /**
     * Gets the Raft consensus instance.
     */
    public RaftConsensus getConsensus() {
        return consensus;
    }

    /**
     * Gets the Raft log instance.
     */
    public RaftLog getLog() {
        return log;
    }

    /**
     * Gets the Raft network instance.
     */
    public RaftNetwork getNetwork() {
        return network;
    }
} 