@0xb5e8f3a2c1d4e6f7;

# LAIC Skill Contract Schema
# Defines the contract between skill providers and consumers

struct SkillDescriptor {
    # Unique identifier for the skill
    id @0 :Text;

    # Human-readable name
    name @1 :Text;

    # Version string (semver)
    version @2 :Text;

    # Input schema (JSON Schema bytes)
    inputSchema @3 :Data;

    # Output schema (JSON Schema bytes)
    outputSchema @4 :Data;

    # Optional metadata
    metadata @5 :List(KeyValue);
}

struct SkillInvocation {
    # Skill identifier
    skillId @0 :Text;

    # Unique request ID for correlation
    requestId @1 :UInt64;

    # Payload data (Arrow IPC bytes)
    payload @2 :Data;

    # Timestamp in nanoseconds since epoch
    timestamp @3 :UInt64;
}

struct SkillResponse {
    # Request ID for correlation
    requestId @0 :UInt64;

    # Response status
    status @1 :ResponseStatus;

    # Payload data (Arrow IPC bytes)
    payload @2 :Data;

    # Error message (if status is error)
    errorMessage @3 :Text;
}

enum ResponseStatus {
    success @0;
    error @1;
    timeout @2;
}

struct KeyValue {
    key @0 :Text;
    value @1 :Text;
}
