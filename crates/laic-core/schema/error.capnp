@0xc2d3e4f5a6b7c8d9;

# LAIC Error Schema
# Defines error types for LAIC communication

struct Error {
    # Error code
    code @0 :ErrorCode;

    # Human-readable message
    message @1 :Text;

    # Optional details
    details @2 :Text;

    # Source of the error
    source @3 :Text;
}

enum ErrorCode {
    # Success (no error)
    ok @0;

    # Connection errors
    connectionFailed @1;
    connectionTimeout @2;
    connectionClosed @3;

    # Protocol errors
    invalidMessage @4;
    unsupportedVersion @5;
    schemaMismatch @6;

    # Resource errors
    resourceNotFound @7;
    resourceBusy @8;
    resourceExhausted @9;

    # Internal errors
    internalError @10;
    notImplemented @11;
}
