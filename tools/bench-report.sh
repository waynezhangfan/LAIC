#!/usr/bin/env bash
# ============================================================================
# LAIC Benchmark Report Generator
#
# Runs all gateway benchmarks and generates a Markdown summary table.
#
# Usage:
#   ./tools/bench-report.sh          # Run all benchmarks + generate report
#   ./tools/bench-report.sh --skip   # Generate report from existing data only
#
# Output:
#   target/bench-report.md
# ============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CRITERION_DIR="$PROJECT_ROOT/target/criterion"
REPORT_FILE="$PROJECT_ROOT/target/bench-report.md"

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[0;33m'
NC='\033[0m' # No Color

info()  { echo -e "${GREEN}[INFO]${NC}  $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; }

# -----------------------------------------------------------------------
# Step 1: Optionally run benchmarks
# -----------------------------------------------------------------------
if [[ "${1:-}" != "--skip" ]]; then
    info "Building workspace (release profile)..."
    cd "$PROJECT_ROOT"
    cargo build -p hello-skill -p laic-gateway --release 2>&1

    info "Running IPC benchmarks (hello-skill)..."
    cargo bench -p hello-skill 2>&1 || warn "IPC benchmarks failed (non-fatal)"

    info "Running Gateway latency benchmarks..."
    cargo bench -p laic-gateway --bench gateway_latency --features dangerous-insecure-tls 2>&1 || warn "Latency benchmarks failed"

    info "Running Gateway throughput benchmarks..."
    cargo bench -p laic-gateway --bench gateway_throughput --features dangerous-insecure-tls 2>&1 || warn "Throughput benchmarks failed"

    info "Running Gateway blob benchmarks..."
    cargo bench -p laic-gateway --bench gateway_blob --features dangerous-insecure-tls 2>&1 || warn "Blob benchmarks failed"
else
    info "Skipping benchmark execution (--skip), using existing data."
fi

# -----------------------------------------------------------------------
# Step 2: Parse criterion results
# -----------------------------------------------------------------------
if [[ ! -d "$CRITERION_DIR" ]]; then
    error "No criterion output found at $CRITERION_DIR"
    error "Run benchmarks first: $0"
    exit 1
fi

# Extract mean time (ns) from estimates.json
# Args: group_id function_id value_str
get_mean_ns() {
    local dir="$CRITERION_DIR/$1/$2/$3/new/estimates.json"
    if [[ -f "$dir" ]]; then
        # Use python for JSON parsing (portable)
        python3 -c "
import json, sys
with open(sys.argv[1]) as f:
    d = json.load(f)
print(d['mean']['point_estimate'])
" "$dir" 2>/dev/null || echo "N/A"
    else
        echo "N/A"
    fi
}

# Format nanoseconds to human-readable
format_time() {
    local ns="$1"
    if [[ "$ns" == "N/A" ]]; then
        echo "N/A"
        return
    fi
    python3 -c "
ns = float('$ns')
if ns < 1000:
    print(f'{ns:.0f} ns')
elif ns < 1_000_000:
    print(f'{ns/1000:.1f} us')
elif ns < 1_000_000_000:
    print(f'{ns/1_000_000:.2f} ms')
else:
    print(f'{ns/1_000_000_000:.2f} s')
" 2>/dev/null || echo "N/A"
}

# Calculate throughput in MiB/s given time_ns and size_bytes
calc_throughput() {
    local ns="$1"
    local bytes="$2"
    if [[ "$ns" == "N/A" || "$bytes" == "0" ]]; then
        echo "N/A"
        return
    fi
    python3 -c "
ns = float('$ns')
b = float('$bytes')
if ns > 0:
    mib_s = (b / (1024*1024)) / (ns / 1e9)
    if mib_s >= 1.0:
        print(f'{mib_s:.1f} MiB/s')
    else:
        kib_s = (b / 1024) / (ns / 1e9)
        print(f'{kib_s:.1f} KiB/s')
else:
    print('N/A')
" 2>/dev/null || echo "N/A"
}

# -----------------------------------------------------------------------
# Step 3: Generate Markdown report
# -----------------------------------------------------------------------
info "Generating report: $REPORT_FILE"

{
    echo "# LAIC Benchmark Report"
    echo ""
    echo "Generated: $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
    echo ""
    echo "Machine: $(uname -s) $(uname -m), $(nproc 2>/dev/null || echo '?') cores"
    echo ""

    # --- Gateway Call Latency ---
    echo "## Gateway Call Latency"
    echo ""
    echo "Full round-trip: QUIC Client -> Gateway -> IPC -> Provider -> Response"
    echo ""
    echo "| Payload | Mean Latency | Throughput |"
    echo "|---------|-------------|------------|"
    for size_label in "64b:64" "1kb:1024" "8kb:8192" "32kb:32768" "60kb:60000"; do
        label="${size_label%%:*}"
        bytes="${size_label##*:}"
        ns=$(get_mean_ns "gateway_call_latency" "echo" "$label")
        time_str=$(format_time "$ns")
        tp=$(calc_throughput "$ns" "$bytes")
        echo "| ${label^^} | $time_str | $tp |"
    done
    echo ""

    # --- Gateway Sequential Throughput ---
    echo "## Gateway Sequential Throughput"
    echo ""
    echo "Back-to-back 1KB calls on a single QUIC connection."
    echo ""
    echo "| Batch Size | Mean Time | Calls/sec |"
    echo "|-----------|-----------|-----------|"
    for n in 1 10 50; do
        ns=$(get_mean_ns "gateway_sequential_throughput" "1kb_calls" "$n")
        time_str=$(format_time "$ns")
        if [[ "$ns" != "N/A" ]]; then
            cps=$(python3 -c "
ns = float('$ns')
if ns > 0:
    print(f'{$n / (ns / 1e9):.1f}')
else:
    print('N/A')
" 2>/dev/null || echo "N/A")
        else
            cps="N/A"
        fi
        echo "| $n | $time_str | $cps |"
    done
    echo ""

    # --- Gateway Streaming Throughput ---
    echo "## Gateway Streaming Throughput"
    echo ""
    echo "StreamingEchoSkill: payload sent, echoed back in 64-byte chunks."
    echo ""
    echo "| Payload | Mean Time | Throughput |"
    echo "|---------|-----------|------------|"
    for size_label in "1kb:1024" "8kb:8192" "32kb:32768"; do
        label="${size_label%%:*}"
        bytes="${size_label##*:}"
        ns=$(get_mean_ns "gateway_streaming_throughput" "stream_echo" "$label")
        time_str=$(format_time "$ns")
        tp=$(calc_throughput "$ns" "$bytes")
        echo "| ${label^^} | $time_str | $tp |"
    done
    echo ""

    # --- Gateway Blob Upload ---
    echo "## Gateway Blob Upload Throughput"
    echo ""
    echo "Blob upload via QUIC (64KB chunks), includes checksum validation."
    echo ""
    echo "| Blob Size | Mean Time | Throughput |"
    echo "|-----------|-----------|------------|"
    for size_label in "4kb:4096" "64kb:65536" "256kb:262144" "1mb:1048576"; do
        label="${size_label%%:*}"
        bytes="${size_label##*:}"
        ns=$(get_mean_ns "gateway_blob_upload" "upload" "$label")
        time_str=$(format_time "$ns")
        tp=$(calc_throughput "$ns" "$bytes")
        echo "| ${label^^} | $time_str | $tp |"
    done
    echo ""

    # --- Gateway Blob Download ---
    echo "## Gateway Blob Download Throughput"
    echo ""
    echo "Blob download via QUIC (1MB chunks from gateway memory)."
    echo ""
    echo "| Blob Size | Mean Time | Throughput |"
    echo "|-----------|-----------|------------|"
    for size_label in "4kb:4096" "64kb:65536" "256kb:262144" "1mb:1048576"; do
        label="${size_label%%:*}"
        bytes="${size_label##*:}"
        ns=$(get_mean_ns "gateway_blob_download" "download" "$label")
        time_str=$(format_time "$ns")
        tp=$(calc_throughput "$ns" "$bytes")
        echo "| ${label^^} | $time_str | $tp |"
    done
    echo ""

    # --- Chunk Size Impact ---
    echo "## Chunk Size Impact on Upload (256KB blob)"
    echo ""
    echo "| Chunk Size | Mean Time | Throughput | Chunks |"
    echo "|-----------|-----------|------------|--------|"
    for cs_label in "4kb_chunks:4096" "16kb_chunks:16384" "64kb_chunks:65536" "256kb_chunks:262144"; do
        label="${cs_label%%:*}"
        cs_bytes="${cs_label##*:}"
        ns=$(get_mean_ns "gateway_blob_chunk_impact" "upload_256kb" "$label")
        time_str=$(format_time "$ns")
        tp=$(calc_throughput "$ns" "262144")
        chunks=$((262144 / cs_bytes))
        echo "| ${label^^} | $time_str | $tp | $chunks |"
    done
    echo ""

    # --- IPC Direct (if available) ---
    if [[ -d "$CRITERION_DIR/ipc_latency" || -d "$CRITERION_DIR/ipc_throughput" || -d "$CRITERION_DIR/zero_copy_latency" ]]; then
        echo "## IPC Direct Benchmarks (Local, No Gateway)"
        echo ""
        echo "Baseline: Provider <-> Consumer via shared memory IPC."
        echo ""

        # Try to find and parse IPC bench results
        for dir in "$CRITERION_DIR"/*/; do
            group=$(basename "$dir")
            if [[ "$group" == gateway_* || "$group" == "report" ]]; then
                continue
            fi
            echo "### $group"
            echo ""
            # List all sub-benchmarks
            find "$dir" -name "estimates.json" -path "*/new/*" 2>/dev/null | while read -r est; do
                rel="${est#$dir}"
                bench_name="${rel%%/new/*}"
                ns=$(python3 -c "
import json, sys
with open(sys.argv[1]) as f:
    d = json.load(f)
print(d['mean']['point_estimate'])
" "$est" 2>/dev/null || echo "N/A")
                time_str=$(format_time "$ns")
                echo "- **$bench_name**: $time_str"
            done
            echo ""
        done
    fi

    echo "---"
    echo ""
    echo "*Report generated by \`tools/bench-report.sh\`*"

} > "$REPORT_FILE"

info "Report written to: $REPORT_FILE"
echo ""
cat "$REPORT_FILE"
