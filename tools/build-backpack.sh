#!/bin/sh
# Build the one-file distribution. Keep the signing key out of build tools.
set -eu
unset RELEASE_SIGNING_KEY
output=$1
ldflags=$2
os=$(go env GOOS)
arch=$(go env GOARCH)
export CGO_ENABLED=0
case "$os/$arch" in
    linux/amd64) cpu=x86_64 ;;
    linux/arm64) cpu=aarch64 ;;
    *) exec go build -trimpath -ldflags "$ldflags" -o "$output" . ;;
esac
target="$cpu-unknown-linux-musl"
scratch=$(mktemp -d)
worker=cmd/wssmux-worker.bin
# Claim the generated input exclusively. Concurrent builds must never embed a
# different architecture. Leave any pre-existing file alone.
if ! (set -C; : > "$worker") 2>/dev/null; then
    rmdir "$scratch"
    echo "Cannot reserve $worker for this build" >&2
    exit 1
fi
trap 'rm -f "$worker" "$scratch/cc" "$scratch/ar"; rmdir "$scratch"' EXIT
trap 'exit 1' HUP INT TERM
cat > "$scratch/cc" <<EOF
#!/bin/sh
exec zig cc -target $cpu-linux-musl "\$@"
EOF
printf '%s\n' '#!/bin/sh' 'exec zig ar "$@"' > "$scratch/ar"
chmod 700 "$scratch/cc" "$scratch/ar"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/experimental/wssmux/target}"
case "$CARGO_TARGET_DIR" in
    /*) ;;
    *) CARGO_TARGET_DIR="$PWD/$CARGO_TARGET_DIR" ;;
esac
(
    cd experimental/wssmux
    host=$(rustc -vV | sed -n 's/^host: //p')
    lld="$(rustc --print sysroot)/lib/rustlib/$host/bin/rust-lld"
    case "$cpu" in
        x86_64) export CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER="$lld" ;;
        aarch64) export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER="$lld" ;;
    esac
    var=${cpu}_unknown_linux_musl
    export "CC_$var=$scratch/cc" "AR_$var=$scratch/ar" CRATE_CC_NO_DEFAULTS=1
    export "CFLAGS_$var=-fPIC -O3 -ffunction-sections -fdata-sections"
    cargo build --locked --release --target "$target" -p wssmux
)
cp "$CARGO_TARGET_DIR/$target/release/wssmux" "$worker"
go build -tags=wssmux_rust -trimpath -ldflags "$ldflags" -o "$output" .
