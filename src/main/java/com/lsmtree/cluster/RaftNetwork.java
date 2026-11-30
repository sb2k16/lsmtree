package com.lsmtree.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Handles network communication for Raft consensus protocol.
 * Manages RPC calls for vote requests, heartbeats, and log replication.
 */
@Component
public class RaftNetwork {
    
    private static final Logger logger = LoggerFactory.getLogger(RaftNetwork.class);
    
    @Value("${cluster.node.port:8080}")
    private int port;
    
    private final String nodeId;
    private final RaftConsensus consensus;
    private final RaftLog log;
    
    private final ServerSocket serverSocket;
    private final ExecutorService executor;
    private final ConcurrentHashMap<String, Socket> connections;
    private volatile boolean running;

    public RaftNetwork(String nodeId, RaftConsensus consensus, RaftLog log) throws IOException {
        this.nodeId = nodeId;
        this.consensus = consensus;
        this.log = log;
        this.serverSocket = new ServerSocket(port);
        this.executor = Executors.newCachedThreadPool();
        this.connections = new ConcurrentHashMap<>();
        this.running = false;
    }

    /**
     * Starts the network server.
     */
    public void start() {
        running = true;
        executor.submit(this::acceptConnections);
        logger.info("Raft network server started on port {}", port);
    }

    /**
     * Stops the network server.
     */
    public void stop() {
        running = false;
        try {
            serverSocket.close();
            executor.shutdown();
            connections.values().forEach(socket -> {
                try {
                    socket.close();
                } catch (IOException e) {
                    logger.warn("Error closing socket", e);
                }
            });
        } catch (IOException e) {
            logger.error("Error stopping network server", e);
        }
    }

    /**
     * Accepts incoming connections.
     */
    private void acceptConnections() {
        while (running) {
            try {
                Socket clientSocket = serverSocket.accept();
                executor.submit(() -> handleClient(clientSocket));
            } catch (IOException e) {
                if (running) {
                    logger.error("Error accepting connection", e);
                }
            }
        }
    }

    /**
     * Handles a client connection.
     */
    private void handleClient(Socket clientSocket) {
        try (ObjectInputStream in = new ObjectInputStream(clientSocket.getInputStream());
             ObjectOutputStream out = new ObjectOutputStream(clientSocket.getOutputStream())) {
            
            while (running && !clientSocket.isClosed()) {
                Object request = in.readObject();
                Object response = handleRequest(request);
                out.writeObject(response);
                out.flush();
            }
        } catch (IOException | ClassNotFoundException e) {
            logger.debug("Client connection closed: {}", e.getMessage());
        } finally {
            try {
                clientSocket.close();
            } catch (IOException e) {
                logger.warn("Error closing client socket", e);
            }
        }
    }

    /**
     * Handles incoming Raft requests.
     */
    private Object handleRequest(Object request) {
        if (request instanceof RaftConsensus.VoteRequest) {
            return consensus.handleVoteRequest((RaftConsensus.VoteRequest) request);
        } else if (request instanceof RaftConsensus.HeartbeatRequest) {
            return consensus.handleHeartbeat((RaftConsensus.HeartbeatRequest) request);
        } else if (request instanceof AppendEntriesRequest) {
            return handleAppendEntries((AppendEntriesRequest) request);
        } else {
            logger.warn("Unknown request type: {}", request.getClass());
            return null;
        }
    }

    /**
     * Handles append entries requests for log replication.
     */
    private AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        try {
            // Check if we can accept this request
            if (request.getTerm() < consensus.getCurrentTerm()) {
                return new AppendEntriesResponse(consensus.getCurrentTerm(), false);
            }
            
            // If request term is greater, become follower
            if (request.getTerm() > consensus.getCurrentTerm()) {
                consensus.becomeFollower(request.getTerm());
            }
            
            // Check if previous log entry matches
            if (request.getPrevLogIndex() > 0) {
                RaftLog.LogEntry prevEntry = log.getEntry(request.getPrevLogIndex());
                if (prevEntry == null || prevEntry.getTerm() != request.getPrevLogTerm()) {
                    return new AppendEntriesResponse(consensus.getCurrentTerm(), false);
                }
            }
            
            // Append new entries
            for (RaftLog.LogEntry entry : request.getEntries()) {
                log.appendEntry(entry, request.getTerm());
            }
            
            // Update commit index
            if (request.getLeaderCommit() > log.getCommitIndex()) {
                long newCommitIndex = Math.min(request.getLeaderCommit(), log.getLastLogIndex());
                log.setCommitIndex(newCommitIndex);
            }
            
            return new AppendEntriesResponse(consensus.getCurrentTerm(), true);
            
        } catch (Exception e) {
            logger.error("Error handling append entries", e);
            return new AppendEntriesResponse(consensus.getCurrentTerm(), false);
        }
    }

    /**
     * Sends a vote request to a peer node.
     */
    public CompletableFuture<RaftConsensus.VoteResponse> sendVoteRequest(String peerId, String peerHost, int peerPort, RaftConsensus.VoteRequest request) {
        return CompletableFuture.supplyAsync(() -> {
            try (Socket socket = new Socket(peerHost, peerPort);
                 ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
                 ObjectInputStream in = new ObjectInputStream(socket.getInputStream())) {
                
                out.writeObject(request);
                out.flush();
                
                Object response = in.readObject();
                if (response instanceof RaftConsensus.VoteResponse) {
                    return (RaftConsensus.VoteResponse) response;
                } else {
                    logger.warn("Unexpected response type from {}: {}", peerId, response.getClass());
                    return new RaftConsensus.VoteResponse(consensus.getCurrentTerm(), false);
                }
                
            } catch (Exception e) {
                logger.warn("Failed to send vote request to {}: {}", peerId, e.getMessage());
                return new RaftConsensus.VoteResponse(consensus.getCurrentTerm(), false);
            }
        }, executor);
    }

    /**
     * Sends a heartbeat to a peer node.
     */
    public CompletableFuture<RaftConsensus.HeartbeatResponse> sendHeartbeat(String peerId, String peerHost, int peerPort, RaftConsensus.HeartbeatRequest request) {
        return CompletableFuture.supplyAsync(() -> {
            try (Socket socket = new Socket(peerHost, peerPort);
                 ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
                 ObjectInputStream in = new ObjectInputStream(socket.getInputStream())) {
                
                out.writeObject(request);
                out.flush();
                
                Object response = in.readObject();
                if (response instanceof RaftConsensus.HeartbeatResponse) {
                    return (RaftConsensus.HeartbeatResponse) response;
                } else {
                    logger.warn("Unexpected response type from {}: {}", peerId, response.getClass());
                    return new RaftConsensus.HeartbeatResponse(consensus.getCurrentTerm(), false);
                }
                
            } catch (Exception e) {
                logger.warn("Failed to send heartbeat to {}: {}", peerId, e.getMessage());
                return new RaftConsensus.HeartbeatResponse(consensus.getCurrentTerm(), false);
            }
        }, executor);
    }

    /**
     * Sends an append entries request to a peer node.
     */
    public CompletableFuture<AppendEntriesResponse> sendAppendEntries(String peerId, String peerHost, int peerPort, AppendEntriesRequest request) {
        return CompletableFuture.supplyAsync(() -> {
            try (Socket socket = new Socket(peerHost, peerPort);
                 ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream());
                 ObjectInputStream in = new ObjectInputStream(socket.getInputStream())) {
                
                out.writeObject(request);
                out.flush();
                
                Object response = in.readObject();
                if (response instanceof AppendEntriesResponse) {
                    return (AppendEntriesResponse) response;
                } else {
                    logger.warn("Unexpected response type from {}: {}", peerId, response.getClass());
                    return new AppendEntriesResponse(consensus.getCurrentTerm(), false);
                }
                
            } catch (Exception e) {
                logger.warn("Failed to send append entries to {}: {}", peerId, e.getMessage());
                return new AppendEntriesResponse(consensus.getCurrentTerm(), false);
            }
        }, executor);
    }

    /**
     * Request for appending log entries (Raft AppendEntries RPC).
     */
    public static class AppendEntriesRequest implements Serializable {
        private static final long serialVersionUID = 1L;
        
        private final long term;
        private final String leaderId;
        private final long prevLogIndex;
        private final long prevLogTerm;
        private final RaftLog.LogEntry[] entries;
        private final long leaderCommit;

        public AppendEntriesRequest(long term, String leaderId, long prevLogIndex, long prevLogTerm, 
                                 RaftLog.LogEntry[] entries, long leaderCommit) {
            this.term = term;
            this.leaderId = leaderId;
            this.prevLogIndex = prevLogIndex;
            this.prevLogTerm = prevLogTerm;
            this.entries = entries;
            this.leaderCommit = leaderCommit;
        }

        // Getters
        public long getTerm() { return term; }
        public String getLeaderId() { return leaderId; }
        public long getPrevLogIndex() { return prevLogIndex; }
        public long getPrevLogTerm() { return prevLogTerm; }
        public RaftLog.LogEntry[] getEntries() { return entries; }
        public long getLeaderCommit() { return leaderCommit; }
    }

    /**
     * Response for append entries request.
     */
    public static class AppendEntriesResponse implements Serializable {
        private static final long serialVersionUID = 1L;
        
        private final long term;
        private final boolean success;

        public AppendEntriesResponse(long term, boolean success) {
            this.term = term;
            this.success = success;
        }

        // Getters
        public long getTerm() { return term; }
        public boolean isSuccess() { return success; }
    }
} 