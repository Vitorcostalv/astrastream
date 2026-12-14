package io.astrastream.cluster;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.util.List;

import static io.astrastream.cluster.RaftGroup.Role.*;
import static org.junit.jupiter.api.Assertions.*;

class RaftRulesTest {
    @TempDir Path dir;
    private static final ClusterConfig.Timing TIMING = new ClusterConfig.Timing(5, 30, 60, 15, 100);

    @Test void electionNeedsDistinctCurrentTermVotesAndHigherTermWins() throws Exception {
        try (var group = new RaftGroup(1, TIMING, dir)) {
            assertEquals(FOLLOWER, group.metrics().role());
            ClusterIntegrationTest.until(() -> { group.tick(); return group.metrics().role() == CANDIDATE; });
            long term = group.metrics().term();
            var vote = group.request(2);
            group.reply(2, vote, new Rpc.Reply(term - 1, true, 0, 0), 0);
            assertEquals(CANDIDATE, group.metrics().role());
            group.reply(2, vote, new Rpc.Reply(term, true, 0, 0), 0);
            assertEquals(LEADER, group.metrics().role());
            group.reply(2, vote, new Rpc.Reply(term, true, 0, 0), 0);
            assertEquals(1, group.metrics().lastIndex());
            assertEquals(0, group.metrics().commit());
            var append = group.request(2);
            group.reply(2, append, new Rpc.Reply(term, true, 1, 0), 0);
            assertEquals(1, group.metrics().commit());
            group.reply(2, append, new Rpc.Reply(term + 1, false, 0, 0), 0);
            assertEquals(FOLLOWER, group.metrics().role());
            assertEquals(term + 1, group.metrics().term());
        }
    }

    @Test void duplicateAcceptedReplyAndDelayedConflictDoNotRegressMatchedIndex() throws Exception {
        try (var group = new RaftGroup(1, TIMING, dir)) {
            ClusterIntegrationTest.until(() -> { group.tick(); return group.metrics().role() == CANDIDATE; });
            long term = group.metrics().term();
            var vote = group.request(2);
            group.reply(2, vote, new Rpc.Reply(term, true, 0, 0), 0);
            var append = (Rpc.Append) group.request(2);
            var ack = new Rpc.Reply(term, true, append.previous() + append.entries().size(), 0);
            assertEquals(0, group.metrics().commit());
            group.reply(2, append, ack, 0);
            long committed = group.metrics().commit();
            assertTrue(committed > 0);
            group.reply(2, append, ack, 0);
            group.reply(2, append, new Rpc.Reply(term, false, 0, 1), 0);
            var next = (Rpc.Append) group.request(2);
            assertEquals(ack.match(), next.previous());
            assertEquals(committed, group.metrics().commit());
            assertTrue(next.entries().isEmpty());
        }
    }

    @Test void distinctCandidatesCannotObtainSameVoteEvenAcrossRestart() throws Exception {
        try (var group = new RaftGroup(1, TIMING, dir)) {
            assertTrue(group.receive(2, new Rpc.Vote(1, 0, 0)).success());
            assertTrue(group.receive(2, new Rpc.Vote(1, 0, 0)).success());
            assertFalse(group.receive(3, new Rpc.Vote(1, 0, 0)).success());
        }
        try (var group = new RaftGroup(1, TIMING, dir)) {
            assertFalse(group.receive(3, new Rpc.Vote(1, 0, 0)).success());
            assertTrue(group.receive(3, new Rpc.Vote(2, 0, 0)).success());
            assertFalse(group.receive(2, new Rpc.Vote(1, 0, 0)).success());
        }
    }

    @Test void conflictBacktracksAndOldTermCannotCommitByReplicaCountAlone() throws Exception {
        try (var disk = new RaftDisk(dir)) {
            disk.save(new RaftDisk.State(1, 2, 0));
            disk.append(new RaftDisk.Entry(1, Projection.command(10, null, new byte[]{42})));
        }
        try (var group = new RaftGroup(1, TIMING, dir)) {
            ClusterIntegrationTest.until(() -> { group.tick(); return group.metrics().role() == CANDIDATE; });
            long term = group.metrics().term();
            group.reply(2, group.request(2), new Rpc.Reply(term, true, 0, 0), 0);
            var first = (Rpc.Append) group.request(2);
            assertEquals(1, first.previous());
            group.reply(2, first, new Rpc.Reply(term, false, 0, 1), 0);
            var retried = (Rpc.Append) group.request(2);
            assertEquals(0, retried.previous());
            // Acknowledge a heartbeat through index 1, not the current-term no-op at index 2.
            var oldOnly = new Rpc.Append(term, 1, 1, 0, List.of());
            group.reply(3, oldOnly, new Rpc.Reply(term, true, 1, 0), 0);
            assertEquals(0, group.metrics().commit());
            group.reply(2, retried, new Rpc.Reply(term, true, 2, 0), 0);
            assertEquals(2, group.metrics().commit());
            assertArrayEquals(new byte[]{42}, group.fetch(false, 0, 4, 300).records().getFirst().value());
        }
    }

    @Test void delayedAppendAndVoteResponsesCannotUndoNewerTerm() throws Exception {
        try (var group = new RaftGroup(2, TIMING, dir)) {
            var recent = new Rpc.Append(4, 0, 0, 0, List.of());
            assertTrue(group.receive(3, recent).success());
            var delayed = new Rpc.Append(2, 0, 0, 0, List.of());
            assertFalse(group.receive(1, delayed).success());
            assertFalse(group.receive(1, new Rpc.Vote(3, 0, 0)).success());
            assertEquals(4, group.metrics().term());
            assertEquals(3, group.metrics().leader());
            assertEquals(FOLLOWER, group.metrics().role());
        }
    }

    @Test void heartbeatCommitsOnlyMatchedPrefixAndConflictReplacesUncommittedSuffix() throws Exception {
        try (var group = new RaftGroup(2, TIMING, dir)) {
            var first = new RaftDisk.Entry(1, Projection.command(10, null, new byte[]{1}));
            var conflict = new RaftDisk.Entry(1, Projection.command(11, null, new byte[]{2}));
            assertTrue(group.receive(1, new Rpc.Append(1, 0, 0, 0, List.of(first, conflict))).success());
            assertFalse(group.receive(3, new Rpc.Vote(2, 1, 1)).success());
            assertTrue(group.receive(3, new Rpc.Append(2, 1, 1, 2, List.of())).success());
            assertEquals(1, group.metrics().commit());
            assertFalse(group.receive(1, new Rpc.Append(1, 1, 1, 2, List.of())).success());
            var replacement = new RaftDisk.Entry(2, Projection.command(12, null, new byte[]{3}));
            assertTrue(group.receive(3, new Rpc.Append(2, 1, 1, 2, List.of(replacement))).success());
            assertEquals(2, group.metrics().applied());
            assertArrayEquals(new byte[]{3}, group.fetch(false, 1, 4, 300).records().getFirst().value());
        }
    }
}
