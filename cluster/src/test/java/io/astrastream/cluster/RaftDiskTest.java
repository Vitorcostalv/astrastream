package io.astrastream.cluster;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;

class RaftDiskTest {
    @TempDir Path dir;

    @Test void persistsTermVoteAndCommitAndOnlyTruncatesUncommittedSuffix() throws Exception {
        try (var disk = new RaftDisk(dir)) {
            disk.save(new RaftDisk.State(1, 2, 0));
            assertEquals(1, disk.append(new RaftDisk.Entry(1, new byte[]{1})));
            disk.save(new RaftDisk.State(1, 2, 1));
            disk.append(new RaftDisk.Entry(1, new byte[]{2}));
            assertThrows(IOException.class, () -> disk.save(new RaftDisk.State(1, 3, 1)));
            assertThrows(IOException.class, () -> disk.truncateFrom(1));
            disk.truncateFrom(2);
            disk.save(new RaftDisk.State(2, 1, 1));
            assertEquals(2, disk.append(new RaftDisk.Entry(2, new byte[]{9})));
        }
        try (var disk = new RaftDisk(dir)) {
            assertEquals(new RaftDisk.State(2, 1, 1), disk.state());
            assertEquals(2, disk.size());
            assertArrayEquals(new byte[]{1}, disk.read(1).command());
            assertArrayEquals(new byte[]{9}, disk.read(2).command());
        }
    }

    @Test void truncatesIncompleteTailButRejectsCorruptCompleteRecord() throws Exception {
        try (var disk = new RaftDisk(dir)) {
            disk.save(new RaftDisk.State(1, 1, 0));
            disk.append(new RaftDisk.Entry(1, new byte[]{4}));
            disk.save(new RaftDisk.State(1, 1, 1));
            disk.append(new RaftDisk.Entry(1, new byte[200]));
        }
        Path path = dir.resolve("raft.log");
        byte[] intact = Files.readAllBytes(path);
        Files.write(path, Arrays.copyOf(intact, intact.length - 1));
        try (var disk = new RaftDisk(dir)) { assertEquals(1, disk.size()); }
        intact[intact.length - 5] ^= 3;
        Files.write(path, intact);
        assertThrows(IOException.class, () -> new RaftDisk(dir));
        assertArrayEquals(intact, Files.readAllBytes(path));
    }

    @Test void refusesLostCommittedEntryAndBadStateChecksum() throws Exception {
        try (var disk = new RaftDisk(dir)) {
            disk.save(new RaftDisk.State(1, 1, 0));
            disk.append(new RaftDisk.Entry(1, new byte[]{4}));
            disk.save(new RaftDisk.State(1, 1, 1));
        }
        Path path = dir.resolve("raft.log");
        byte[] log = Files.readAllBytes(path);
        Files.write(path, new byte[0]);
        assertThrows(IOException.class, () -> new RaftDisk(dir));
        Files.write(path, log);
        Path state = dir.resolve("term-vote-commit");
        byte[] bytes = Files.readAllBytes(state);
        bytes[12] ^= 3;
        Files.write(state, bytes);
        assertThrows(IOException.class, () -> new RaftDisk(dir));
    }

    @Test void durableStateIoFailureHaltsGroupRatherThanAcknowledgingVote() throws Exception {
        Path state = dir.resolve("term-vote-commit");
        try (var group = new RaftGroup(1, ClusterConfig.Timing.defaults(), dir)) {
            byte[] original = Files.readAllBytes(state);
            Files.delete(state);
            Files.createDirectory(state);
            Files.writeString(state.resolve("occupied"), "prevent a file from replacing this directory");
            try {
                assertThrows(IOException.class, () -> group.receive(2, new Rpc.Vote(1, 0, 0)));
                assertNull(group.request(2));
                assertThrows(IOException.class, () -> group.fetch(false, 0, 1, 128));
            } finally {
                Files.delete(state.resolve("occupied"));
                Files.delete(state);
                Files.write(state, original);
            }
        }
        try (var recovered = new RaftGroup(1, ClusterConfig.Timing.defaults(), dir)) {
            assertEquals(0, recovered.metrics().term());
            assertTrue(recovered.receive(3, new Rpc.Vote(1, 0, 0)).success());
        }
    }

    @Test void recoversCrashBetweenCommitAndProjectionAndNeverDuplicatesAppliedRecord() throws Exception {
        var commandOne = Projection.command(99, null, new byte[]{1});
        var commandTwo = Projection.command(100, new byte[]{9}, new byte[]{2});
        try (var disk = new RaftDisk(dir); var projection = new Projection(dir.resolve("events"))) {
            disk.save(new RaftDisk.State(1, 2, 0));
            disk.append(new RaftDisk.Entry(1, commandOne));
            disk.append(new RaftDisk.Entry(1, commandTwo));
            disk.append(new RaftDisk.Entry(1, Projection.command(101, null, new byte[]{3})));
            disk.save(new RaftDisk.State(1, 2, 2));
            assertEquals(0, projection.apply(commandOne));
        }
        for (int attempt = 0; attempt < 3; attempt++) {
            try (var group = new RaftGroup(1, ClusterConfig.Timing.defaults(), dir)) {
                var batch = group.fetch(false, 0, 10, 1024);
                assertEquals(2, batch.highWatermark());
                assertEquals(99, batch.records().get(0).timestampMillis());
                assertArrayEquals(new byte[]{2}, batch.records().get(1).value());
                assertEquals(2, group.metrics().applied());
            }
        }
    }
}
