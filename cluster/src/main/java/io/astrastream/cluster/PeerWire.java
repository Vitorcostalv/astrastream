package io.astrastream.cluster;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

final class PeerWire {
    static final int CHALLENGE = 32;
    private static final int HEADER = 10, AUTH = 32, CRC = 4, MAGIC = 0x41535250, VERSION = 1;
    private static final int MAX = (2 << 20) + 4096;
    private static final int VOTE = 1, APPEND = 2, HEARTBEAT = 3, STATUS = 4, ANNOUNCE = 5, REPLY = 128;

    record Message(int from, int to, int group, int op, byte[] payload) { }
    private PeerWire() { }

    static byte[] request(int from, int to, int group, Rpc.Request rpc, byte[] challenge, byte[] key) throws IOException {
        return switch (rpc) {
            case Rpc.Vote vote -> pack(from, to, group, VOTE, ByteBuffer.allocate(24).putLong(vote.term())
                    .putLong(vote.lastIndex()).putLong(vote.lastTerm()).array(), challenge, key);
            case Rpc.Append a -> {
                int n = 34;
                for (var e : a.entries()) n = Math.addExact(n, 12 + e.command().length);
                if (n > MAX - HEADER - AUTH - CRC) throw new IOException("Internal append too large");
                var data = ByteBuffer.allocate(n).putLong(a.term()).putLong(a.previous()).putLong(a.previousTerm())
                        .putLong(a.commit()).putShort((short) a.entries().size());
                for (var e : a.entries()) data.putLong(e.term()).putInt(e.command().length).put(e.command());
                yield pack(from, to, group, appendOperation(a), data.array(), challenge, key);
            }
            case Rpc.StatusRequest ignored -> pack(from, to, group, STATUS, new byte[0], challenge, key);
        };
    }

    static Rpc.Request parseRequest(Message message) throws IOException {
        ByteBuffer b = ByteBuffer.wrap(message.payload());
        if (message.op() == STATUS && !b.hasRemaining()) return new Rpc.StatusRequest();
        if (message.op() == VOTE && b.remaining() == 24) {
            long term = positive(b.getLong()), last = nonnegative(b.getLong()), lastTerm = nonnegative(b.getLong());
            if (lastTerm > term || (last == 0) != (lastTerm == 0)) throw new IOException("Bad vote log position");
            return new Rpc.Vote(term, last, lastTerm);
        }
        if ((message.op() != APPEND && message.op() != HEARTBEAT && message.op() != ANNOUNCE) || b.remaining() < 34)
            throw new IOException("Unknown or incomplete internal request");
        long term = positive(b.getLong()), previous = nonnegative(b.getLong()), previousTerm = nonnegative(b.getLong()),
                commit = nonnegative(b.getLong());
        int count = Short.toUnsignedInt(b.getShort());
        if (count > 16 || (message.op() != ANNOUNCE && (count == 0) != (message.op() == HEARTBEAT)) ||
                (previous == 0) != (previousTerm == 0) || previousTerm > term)
            throw new IOException("Invalid append metadata");
        List<RaftDisk.Entry> entries = new ArrayList<>();
        long lastTerm = previousTerm;
        for (int i = 0; i < count; i++) {
            if (b.remaining() < 12) throw new IOException("Missing entry metadata");
            long t = b.getLong();
            int n = b.getInt();
            if (n < 0 || n > RaftDisk.MAX_ENTRY || n > b.remaining() || t <= 0 || t < lastTerm || t > term)
                throw new IOException("Bad internal entry");
            byte[] payload = new byte[n];
            b.get(payload);
            Projection.validate(payload);
            entries.add(new RaftDisk.Entry(t, payload));
            lastTerm = t;
        }
        if (b.hasRemaining()) throw new IOException("Trailing internal bytes");
        return new Rpc.Append(term, previous, previousTerm, commit, entries, message.op() == ANNOUNCE);
    }

    static byte[] reply(Message request, Rpc.Reply reply, byte[] challenge, byte[] key) throws IOException {
        var b = ByteBuffer.allocate(25).putLong(reply.term()).put((byte) (reply.success() ? 1 : 0))
                .putLong(reply.match()).putLong(reply.conflict());
        return pack(request.to(), request.from(), request.group(), request.op() | REPLY, b.array(), challenge, key);
    }

    static Rpc.Reply parseReply(Message response, int expectedFrom, int expectedTo, int group, Rpc.Request request)
            throws IOException {
        int op = switch (request) {
            case Rpc.Vote ignored -> VOTE;
            case Rpc.Append append -> appendOperation(append);
            case Rpc.StatusRequest ignored -> STATUS;
        };
        if (response.from() != expectedFrom || response.to() != expectedTo || response.group() != group ||
                response.op() != (op | REPLY) || response.payload().length != 25) throw new IOException("Mismatched peer reply");
        var data = ByteBuffer.wrap(response.payload());
        long term = nonnegative(data.getLong());
        int ok = data.get();
        long match = nonnegative(data.getLong()), conflict = nonnegative(data.getLong());
        if (ok != 1 && ok != 0) throw new IOException("Invalid reply flag");
        return new Rpc.Reply(term, ok == 1, match, conflict);
    }

    private static int appendOperation(Rpc.Append append) {
        if (append.announcement()) return ANNOUNCE;
        return append.entries().isEmpty() ? HEARTBEAT : APPEND;
    }

    private static byte[] pack(int from, int to, int group, int op, byte[] payload, byte[] challenge, byte[] key)
            throws IOException {
        int length = HEADER + payload.length + AUTH + CRC;
        if (length > MAX) throw new IOException("Peer message too large");
        byte[] body = new byte[length];
        var data = ByteBuffer.wrap(body);
        data.putInt(MAGIC).put((byte) VERSION).put((byte) op).put((byte) from).put((byte) to)
                .putShort((short) group).put(payload);
        data.put(auth(body, data.position(), challenge, key)).putInt(RaftDisk.crc(body, length - CRC));
        return ByteBuffer.allocate(4 + length).putInt(length).put(body).array();
    }

    static Message read(DataInputStream input, byte[] challenge, byte[] key) throws IOException {
        int length = input.readInt();
        if (length < HEADER + AUTH + CRC || length > MAX) throw new IOException("Bad internal frame length");
        byte[] body = new byte[length];
        input.readFully(body);
        var data = ByteBuffer.wrap(body);
        int signed = length - AUTH - CRC;
        if (data.getInt() != MAGIC || data.get() != VERSION ||
                data.getInt(length - CRC) != RaftDisk.crc(body, length - CRC) ||
                !MessageDigest.isEqual(auth(body, signed, challenge, key), Arrays.copyOfRange(body, signed, length - CRC)))
            throw new IOException("Internal frame integrity or authentication failure");
        int op = Byte.toUnsignedInt(data.get());
        int from = Byte.toUnsignedInt(data.get()), to = Byte.toUnsignedInt(data.get());
        int group = Short.toUnsignedInt(data.getShort());
        if (!ClusterConfig.membershipId(from) || !ClusterConfig.membershipId(to) || from == to)
            throw new IOException("Invalid peer identity");
        return new Message(from, to, group, op, Arrays.copyOfRange(body, HEADER, signed));
    }

    private static byte[] auth(byte[] data, int length, byte[] challenge, byte[] key) throws IOException {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            mac.update(challenge);
            mac.update(data, 0, length);
            return mac.doFinal();
        } catch (GeneralSecurityException ex) { throw new IOException("Internal authentication unavailable", ex); }
    }

    private static long positive(long n) throws IOException {
        if (n <= 0) throw new IOException("Nonpositive internal term");
        return n;
    }

    private static long nonnegative(long n) throws IOException {
        if (n < 0) throw new IOException("Negative internal coordinate");
        return n;
    }
}
