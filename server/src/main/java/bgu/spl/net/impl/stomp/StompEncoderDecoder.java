package bgu.spl.net.impl.stomp;

import bgu.spl.net.api.MessageEncoderDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

public class StompEncoderDecoder implements MessageEncoderDecoder<String> {

    private byte[] bytes = new byte[1 << 10]; // Start with 1k
    private int len = 0;

    @Override
    public String decodeNextByte(byte nextByte) {
        // Notice that STOMP uses the null character ('\u0000') as the delimiter
        // unlike simple text protocols that use newline ('\n').
        if (nextByte == '\u0000') {
            return popString();
        }

        pushByte(nextByte);
        return null; // Not a complete frame yet
    }

    /** Owner-thread observation only; does not infer a valid STOMP command. */
    public int bufferedByteCount() { return len; }

    @Override
    public byte[] encode(String message) {
        // We implicitly append the null-character delimiter to the message.
        // Assumption: The Protocol implementation passes the frame WITHOUT the final '\u0000'.
        return (message + "\u0000").getBytes(StandardCharsets.UTF_8);
    }

    private void pushByte(byte nextByte) {
        if (len >= bytes.length) {
            // Resize strategy: double the size to ensure amortized O(1) performance
            bytes = Arrays.copyOf(bytes, len * 2);
        }

        bytes[len++] = nextByte;
    }

    private String popString() {
        // Decoding using UTF-8 is standard for modern text protocols.
        // We create the string from the buffer (0 to len) and reset the length.
        String result = new String(bytes, 0, len, StandardCharsets.UTF_8);
        len = 0;
        return result;
    }
}