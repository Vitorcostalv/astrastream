package io.astrastream.cluster;

import java.util.List;

final class Rpc {
    private Rpc() { }
    sealed interface Request permits Vote, Append, StatusRequest { }
    record Vote(long term, long lastIndex, long lastTerm) implements Request { }
    record Append(long term, long previous, long previousTerm, long commit, List<RaftDisk.Entry> entries, boolean announcement) implements Request {
        Append(long term, long previous, long previousTerm, long commit, List<RaftDisk.Entry> entries) {
            this(term, previous, previousTerm, commit, entries, false);
        }
        Append { entries = List.copyOf(entries); }
    }
    record StatusRequest() implements Request { }
    record Reply(long term, boolean success, long match, long conflict) { }
}
