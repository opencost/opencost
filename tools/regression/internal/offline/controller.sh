set -eu
if wget -q -T 2 -O /dev/null http://1.1.1.1/ 2>/dev/null; then
  echo 'CONTROLLER_EGRESS_ALLOWED' >&2
  exit 1
fi
echo CONTROLLER_EGRESS_DENIED
mkdir -p /repo /tmp/stage
tar -xf /tmp/source.tar -C /repo
cp /input/stage/kwokctl-linux /tmp/stage/kwokctl
cp /input/stage/kubectl-linux /tmp/stage/kubectl
cp /input/stage/kubectl-linux /tmp/stage/kubectl-linux
set --
if [ "$OMIT_CPU_USAGE" = 1 ]; then set -- "$@" --omit-cpu-usage; fi
if [ "$ZERO_COLLECTOR_CPU" = 1 ]; then set -- "$@" --zero-collector-cpu; fi
if [ "$BINGEN_EXPORT" = 1 ]; then set -- "$@" --bingen-export "$WORKSPACE/bingen-export"; fi
if [ "$BINGEN_INSPECT" = 1 ]; then set -- "$@" --bingen-inspect "$WORKSPACE/bingen-inspect"; fi
if [ "$NATIVE_REPLAY_AGENT" = 1 ]; then set -- "$@" --native-replay-agent "$WORKSPACE/native-replay-agent"; fi
exec "$WORKSPACE/probe-cluster" --docker-host unix:///var/run/docker.sock --repo-root /repo --stage-dir /tmp/stage --linux-arch "$ARCH" --workspace "$WORKSPACE" --output "$WORKSPACE/result" --agent-binary "$WORKSPACE/agent" --anchor "$ANCHOR" --source "$SOURCE" --scenario "$SCENARIO" --collector-fixture "$WORKSPACE/collector-fixture" --run-id "$RUN_ID" --csv-labels --restart-check "$@"
