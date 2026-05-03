package peer;

import java.nio.ByteBuffer;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentHashMap;
import java.util.*;

class PeerSession {
    StringBuilder accumulator = new StringBuilder();

    enum State { READING_HEADER, READING_PAYLOAD }
    State state = State.READING_HEADER;

    ByteBuffer payloadBuffer = null;
    int expectedPayloadSize = 0;
    String currentHeader = null;

    public final Map<String, BitSet> peerBufferMaps = new ConcurrentHashMap<>();
    ConcurrentLinkedQueue<ByteBuffer> pendingWrites = new ConcurrentLinkedQueue<>();

    public int maxPipeline = 4;

    public final Map<String, Set<Integer>> inFlightPieces = new ConcurrentHashMap<>();

    public Set<Integer> getInFlight(String hash) {
        return inFlightPieces.computeIfAbsent(hash,
            k -> Collections.newSetFromMap(new ConcurrentHashMap<>()));
    }
    
    public final Set<String> exhaustedHashes = ConcurrentHashMap.newKeySet();

    public final AtomicInteger consecutiveMalformed = new AtomicInteger(0);
    public static final int MAX_MALFORMED = 3;
 
    public void onGoodMessage() {
        consecutiveMalformed.set(0);
    }
    public boolean onMalformedMessage() {
        return consecutiveMalformed.incrementAndGet() >= MAX_MALFORMED;
    }
}
