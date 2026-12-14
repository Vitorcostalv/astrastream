package io.astrastream.broker.client;

import io.astrastream.broker.protocol.Wire;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static io.astrastream.broker.protocol.Wire.*;
import static org.junit.jupiter.api.Assertions.*;

class ClientValidationTest {
    @Test void rejectsMismatchedCorrelationAndClosesBadConnection() throws Exception {
        invalid(r -> new Frame(r.operation() | RESPONSE, r.id() + 1, new Writer().u16(0).finish()), BrokerClient::ping);
    }

    @Test void rejectsUnknownStatus() throws Exception {
        invalid(r -> new Frame(r.operation() | RESPONSE, r.id(), new Writer().u16(400).finish()), BrokerClient::ping);
    }

    @Test void rejectsTrailingDataOnSuccessfulResponse() throws Exception {
        invalid(r -> new Frame(r.operation() | RESPONSE, r.id(), new Writer().u16(0).u16(0).finish()), BrokerClient::ping);
    }

    @Test void fetchRejectsInvalidCursorMetadataOrRecordSequence() throws Exception {
        invalid(r -> new Frame(r.operation() | RESPONSE, r.id(),
                new Writer().u16(0).i64(1).i64(2).i32(1).finish()), c -> c.fetch("test", 0, 0, 1, 100));
        invalid(r -> new Frame(r.operation() | RESPONSE, r.id(),
                new Writer().u16(0).i64(1).i64(1).i32(1).i64(9).i64(0).blobPair(null, new byte[0]).finish()),
                c -> c.fetch("test", 0, 0, 1, 100));
    }

    @Test void rejectsMalformedTopicsCountAndBadClientConfiguration() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new BrokerClient("127.0.0.1", 0));
        invalid(r -> new Frame(r.operation() | RESPONSE, r.id(), new Writer().u16(0).i32(-1).finish()),
                BrokerClient::listTopics);
    }

    private interface Attempt { void run(BrokerClient client) throws IOException; }

    private static void invalid(Function<Frame, Frame> response, Attempt action) throws Exception {
        try (var server = new ServerSocket(0); var executor = Executors.newSingleThreadExecutor()) {
            server.setSoTimeout(3000);
            var fake = executor.submit(() -> {
                try (var peer = server.accept()) {
                    peer.setSoTimeout(3000);
                    var in = new DataInputStream(peer.getInputStream());
                    Frame request = Wire.read(in, 65536);
                    peer.getOutputStream().write(Wire.encode(response.apply(request), 65536));
                    assertEquals(-1, in.read());
                }
                return null;
            });
            try (var client = new BrokerClient("127.0.0.1", server.getLocalPort(), 3000, 3000, 65536)) {
                assertThrows(IOException.class, () -> action.run(client));
            }
            fake.get(6, TimeUnit.SECONDS);
        }
    }
}
