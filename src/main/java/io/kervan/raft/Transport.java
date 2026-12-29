package io.kervan.raft;

/** Fire-and-forget delivery of a message to another node. Messages may be lost, delayed or reordered. */
public interface Transport {

    void send(String to, Message message);
}
