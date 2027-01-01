#!/bin/sh
# Run as a non-root user with OpenSSH and io_uring. No changes to ~/.ssh are needed.
set -eu

CDPATH='' cd "$(dirname "$0")/.."
dir=$(mktemp -d "$HOME/.bench-ssh.XXXXXXXX")
pid=

cleanup() {
    if [ -n "$pid" ]; then
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    fi
    rm -rf -- "$dir"
}

trap cleanup EXIT
ssh-keygen -q -t ed25519 -N '' -f "$dir/host"
ssh-keygen -q -t ed25519 -N '' -f "$dir/client"
sed 's/^/[127.0.0.1]:39467,[127.0.0.1]:39468 /' "$dir/host.pub" > "$dir/known_hosts"

cat > "$dir/sshd_config" <<EOF
ListenAddress 127.0.0.1
Port 39467
PidFile $dir/pid
HostKey $dir/host
AuthorizedKeysFile $dir/client.pub
AllowUsers $(id -un)
AuthenticationMethods publickey
Subsystem sftp internal-sftp
EOF

cat > "$dir/config" <<EOF
Include $dir/hosts
EOF

cat > "$dir/hosts" <<EOF
Host 127.0.0.1
  ProxyCommand ssh -F $dir/config -o BatchMode=yes -o StrictHostKeyChecking=yes -W %h:%p bench
Host bench 127.0.0.1
  HostName 127.0.0.1
  Port 39467
  IdentityFile $dir/client
  UserKnownHostsFile $dir/known_hosts
EOF

"$(command -v sshd)" -D -e -f "$dir/sshd_config" &
pid=$!

while [ ! -s "$dir/pid" ]; do
    kill -0 "$pid"
    sleep 0.1
done

export BENCH_SSH_CONFIG="$dir/config"
cargo test -p net-benches --test loopback -- --include-ignored
