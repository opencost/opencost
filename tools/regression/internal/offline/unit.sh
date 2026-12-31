set -uo pipefail
SECONDS=0
mkdir -p /work /results
status() { printf '%s\t%s\n' "$1" "$2" >> /results/status.tsv; }
build() {
  name=$1; output=$2; package=$3; flags=${4:-}
  if go build -p 1 ${flags:+-ldflags="$flags"} -o "/results/$output" "$package" > "/results/build-$name.log" 2>&1; then
    status "build-$name" 0
  else
    status "build-$name" 1
  fi
}
if ! command -v curl >/dev/null; then
  echo 'outbound network control could not run: curl is missing' > /results/network.log
  status network 1
elif curl --noproxy '*' --connect-timeout 2 --max-time 3 -fsS http://1.1.1.1/ >/dev/null 2>&1; then
  echo 'outbound network control unexpectedly succeeded' > /results/network.log
  status network 1
else
  echo 'outbound connection was denied' > /results/network.log
  status network 0
fi
if ! tar -xf /tmp/source.tar -C /work; then
  status extract 1
  exit 1
fi
cd /work
if gofmt -l . > /results/format.log 2>&1 && [ ! -s /results/format.log ]; then
  status format 0
else
  status format 1
fi
for entry in root:. core:core prometheus:modules/prometheus-source collector:modules/collector-source pricing-basic:modules/pricing/basic pricing-public:modules/pricing/public; do
  name=${entry%%:*}; dir=${entry#*:}
  cd "/work/$dir" || exit 1
  if go test -p 1 ./... -coverprofile="/results/$name.coverage" > "/results/$name-test.log" 2>&1; then
    status "test-$name" 0
  else
    status "test-$name" 1
  fi
  if go vet -p 1 ./... > "/results/$name-vet.log" 2>&1; then
    status "vet-$name" 0
  else
    status "vet-$name" 1
  fi
done
cd /work
build agent opencost ./cmd/costmodel
build native-replay-agent opencost-native-replay ./cmd/costmodel '-X github.com/opencost/opencost/modules/collector-source/pkg/collector.regressionReplayOnly=true'
for tool in collector-fixture bingen-export bingen-inspect probe-cluster validate-baseline validate-no-workload validate-time-windows validate-world; do
  build "$tool" "$tool" "./tools/regression/cmd/$tool"
done
printf '%s\n' "$SECONDS" > /results/elapsed-seconds
if [ -r /sys/fs/cgroup/memory.peak ]; then cat /sys/fs/cgroup/memory.peak > /results/memory-peak-bytes; fi
if grep -q "$(printf '\t1')$" /results/status.tsv; then exit 1; fi
