package peer;

import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
class PeerSession {

    StringBuilder accumulator = new StringBuilder();

    enum State { READING_HEADER, READING_PAYLOAD }
    State state = State.READING_HEADER;

    ByteBuffer payloadBuffer = null;
    int expectedPayloadSize = 0;

    String currentHeader = null;
    public final Map<String, java.util.BitSet> peerBufferMaps =new java.util.concurrent.ConcurrentHashMap<>();

    ConcurrentLinkedQueue<ByteBuffer> pendingWrites = new ConcurrentLinkedQueue<>();
}
