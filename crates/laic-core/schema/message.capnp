@0xa1b2c3d4e5f6a7b8;

# LAIC Message Schema
# Defines the message format for LAIC communication

struct Message {
    # Message header
    header @0 :MessageHeader;

    # Message payload (Arrow IPC format)
    payload @1 :Data;
}

struct MessageHeader {
    # Unique message ID
    messageId @0 :UInt64;

    # Correlation ID for request-response
    correlationId @1 :UInt64;

    # Timestamp (nanoseconds since epoch)
    timestamp @2 :UInt64;

    # Message type
    messageType @3 :MessageType;

    # Priority level (0-7, higher = more urgent)
    priority @4 :UInt8;
}

enum MessageType {
    request @0;
    response @1;
    event @2;
    heartbeat @3;
    error @4;
}
