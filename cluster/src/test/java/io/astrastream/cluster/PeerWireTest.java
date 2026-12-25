package io.astrastream.cluster;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;

class PeerWireTest {
    private static final byte[] KEY = new byte[32], CHALLENGE = new byte[32];
    private static final int GROUP = 257;
    @TempDir Path dir;

    private static PeerWire.Message read(byte[] bytes, byte[] challenge, byte[] key) throws IOException {
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            var message = PeerWire.read(input, challenge, key);
            assertEquals(-1, input.read());
            return message;
        }
    }

    private static Rpc.Append roundTrip(Rpc.Append request, int operation) throws IOException {
        var wire = PeerWire.request(1, 2, GROUP, request, CHALLENGE, KEY);
        var message = read(wire, CHALLENGE, KEY);
        assertEquals(1, message.from());
        assertEquals(2, message.to());
        assertEquals(GROUP, message.group());
        assertEquals(operation, message.op());
        var decoded = assertInstanceOf(Rpc.Append.class, PeerWire.parseRequest(message));
        assertEquals(request.term(), decoded.term());
        assertEquals(request.previous(), decoded.previous());
        assertEquals(request.previousTerm(), decoded.previousTerm());
        assertEquals(request.commit(), decoded.commit());
        assertEquals(request.announcement(), decoded.announcement());
        assertEquals(request.entries().size(), decoded.entries().size());
        for (int i = 0; i < request.entries().size(); i++)
            assertTrue(request.entries().get(i).same(decoded.entries().get(i)));
        var result = new Rpc.Reply(request.term(), true, request.previous() + request.entries().size(), 0);
        var response = read(PeerWire.reply(message, result, CHALLENGE, KEY), CHALLENGE, KEY);
        assertEquals(result, PeerWire.parseReply(response, 2, 1, GROUP, request));
        assertThrows(IOException.class, () -> PeerWire.parseReply(response, 2, 1, GROUP + 1, request));
        return decoded;
    }

    @Test void announcementHeartbeatAndAppendPreserveWireOperation() throws Exception {
        var first = new RaftDisk.Entry(2, Projection.command(10, new byte[]{4}, new byte[]{7}));
        var second = new RaftDisk.Entry(3, Projection.NOOP);
        roundTrip(new Rpc.Append(3, 1, 1, 1, List.of(), true), 5);
        roundTrip(new Rpc.Append(3, 1, 1, 1, List.of(first, second), true), 5);
        roundTrip(new Rpc.Append(3, 1, 1, 1, List.of(), false), 3);
        roundTrip(new Rpc.Append(3, 1, 1, 1, List.of(first), false), 2);
        roundTrip(new Rpc.Append(3, 1, 1, 1, List.of(first, second), false), 2);
    }

    @Test void decoderRejectsWrongEntryShapeAndInvalidCoordinates() throws Exception {
        var empty = read(PeerWire.request(1, 2, GROUP,
                new Rpc.Append(2, 0, 0, 0, List.of(), true), CHALLENGE, KEY), CHALLENGE, KEY);
        assertThrows(IOException.class, () -> PeerWire.parseRequest(
                new PeerWire.Message(1, 2, GROUP, 2, empty.payload())));
        var pending = read(PeerWire.request(1, 2, GROUP, new Rpc.Append(2, 0, 0, 0,
                List.of(new RaftDisk.Entry(2, Projection.NOOP)), true), CHALLENGE, KEY), CHALLENGE, KEY);
        assertThrows(IOException.class, () -> PeerWire.parseRequest(
                new PeerWire.Message(1, 2, GROUP, 3, pending.payload())));
        for (var bad : List.of(new Rpc.Append(2, -1, 1, 0, List.of(), true),
                new Rpc.Append(2, 1, 0, 0, List.of(), true),
                new Rpc.Append(2, 1, 3, 0, List.of(), true))) {
            var decoded = read(PeerWire.request(1, 2, GROUP, bad, CHALLENGE, KEY), CHALLENGE, KEY);
            assertThrows(IOException.class, () -> PeerWire.parseRequest(decoded));
        }
    }

    @Test void frameRequiresIntactChecksumAndMatchingCredentials() throws Exception {
        var bytes = PeerWire.request(1, 2, GROUP, new Rpc.Append(2, 0, 0, 0, List.of(), true), CHALLENGE, KEY);
        var wrong = new byte[32];
        wrong[0] = 1;
        assertThrows(IOException.class, () -> read(bytes, CHALLENGE, wrong));
        assertThrows(IOException.class, () -> read(bytes, wrong, KEY));
        var corrupted = bytes.clone();
        corrupted[corrupted.length - 1] ^= 1;
        assertThrows(IOException.class, () -> read(corrupted, CHALLENGE, KEY));
        assertInstanceOf(Rpc.Append.class, PeerWire.parseRequest(read(bytes, CHALLENGE, KEY)));
    }

    @Test void decodedEmptyAnnouncementAppliesOnlyTheVerifiedPrefix() throws Exception {
        var timing = new ClusterConfig.Timing(5, 30, 60, 15, 100);
        try (var group = new RaftGroup(2, timing, dir)) {
            var old = new RaftDisk.Entry(1, Projection.command(10, null, new byte[]{1}));
            var conflicting = new RaftDisk.Entry(1, Projection.command(11, null, new byte[]{2}));
            assertTrue(group.receive(1, new Rpc.Append(1, 0, 0, 0, List.of(old, conflicting))).success());
            assertFalse(group.receive(1, roundTrip(new Rpc.Append(2, 1, 2, 2, List.of(), true), 5)).success());
            assertEquals(0, group.metrics().commit());
            assertEquals(0, group.metrics().applied());
            assertEquals(0, group.fetch(false, 0, 10, 500).highWatermark());
            assertTrue(group.receive(1, roundTrip(new Rpc.Append(2, 1, 1, 2, List.of(), true), 5)).success());
            assertEquals(1, group.metrics().commit());
            assertEquals(1, group.metrics().applied());
            assertEquals(1, group.fetch(false, 0, 10, 500).highWatermark());
            var replacement = new RaftDisk.Entry(2, Projection.command(12, null, new byte[]{3}));
            assertTrue(group.receive(1, roundTrip(new Rpc.Append(2, 1, 1, 2, List.of(replacement), false), 2)).success());
            assertEquals(2, group.metrics().commit());
            assertEquals(2, group.metrics().applied());
            assertArrayEquals(new byte[]{3}, group.fetch(false, 1, 10, 500).records().getFirst().value());
        }
    }
}
