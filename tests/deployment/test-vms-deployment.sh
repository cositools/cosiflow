#!/usr/bin/env bash
# Test COSIflow deployments on AlmaLinux 9 or macOS with Ubuntu amd64 guests.
# Run as a regular user. The deployment helpers use sudo inside the guests.
set -Eeuo pipefail
umask 077
ulimit -c 0

# Each VM is configured with "RAM in GiB  vCPU count".
vm_sizes=(
  [1]='10 4'  # cosi-1: science workers and NFS
  [2]='5 3'   # cosi-2: Airflow services and PostgreSQL
  [3]='4 2'   # cosi-3: MySQL
  [4]='10 4'  # cosi-4: Compose
)

usage() {
  cat <<'EOF'
Usage: bash test-vms-deployment.sh {compose|site} [options]

  compose                Test Docker Compose on cosi-4.
  site                   Test K3s on cosi-1, cosi-2, and cosi-3.
  --recreate-vms         Shut down the current test VMs and create new ones.
                         Keep the previous disks, configuration, and evidence.
  --reuse-vms            Repeat a completed test on the same VMs. Remove COSIflow,
                         FasTP, unused deployment images, and test data from the
                         VMs, including the PostgreSQL and MySQL databases.
                         Keep images used by other containers or pods. Keep Ubuntu,
                         Docker, and K3s (site mode). Save logs and evidence in a new run.
  --workspace DIR        Existing private test directory with mode 700.
                         AlmaLinux: /data01/users/falco/cosi/retest.PsMPfDpZ
                         macOS: $HOME/cosiflow-retest
  --repo DIR             COSIflow checkout. Defaults to the script's repository,
                         then to a cosiflow checkout next to the workspace.
  --ghcr-config FILE     Docker config with a GHCR credential under auths.
                         Defaults to the GHCR entry in the local Docker config.
  -h, --help             Show this help.

Host requirements: x86-64 QEMU, qemu-img, Bash, Python 3 with PyYAML,
Git, curl, and OpenSSH. AlmaLinux uses xorriso. macOS uses hdiutil and TCG.
On AlmaLinux, run: sudo dnf install xorriso python3-pyyaml
On macOS, run: brew install qemu python
Install PyYAML in a Python environment on macOS and activate it before running.

Rerun the same mode without --recreate-vms to resume an interrupted run.
After success, use --recreate-vms for fresh VMs or --reuse-vms to reset the test VMs.
Each new run uses the committed HEAD and reads the Airflow digest from its site YAML.
The GCN helper is built inside the guest. Stage timings are saved in timings.txt.
Set RAM and vCPUs in the vm_sizes table at the top of the script. Changes take
effect on the next VM boot, including when you use --reuse-vms.
EOF
}

die() { printf 'Error: %s\n' "$*" >&2; exit 1; }
log() { printf '\n== %s ==\n' "$*"; }

ubuntu_image=ubuntu-26.04-server-cloudimg-amd64.img
ubuntu_url=https://cloud-images.ubuntu.com/releases/resolute/release-20261016
ubuntu_sha256=5645d0318ad21f643ebb1ac4567514620e9893380b07b0201fda163baa5b7eb5

[[ ${1:-} != -h && ${1:-} != --help ]] || { usage; exit 0; }
mode=${1:-}
case "$mode" in
  compose)
    nodes=(cosi-4)
    shutdown_order=(cosi-4)
    science_mode=compose
    science_node=cosi-4
    ;;
  site)
    nodes=(cosi-1 cosi-2 cosi-3)
    shutdown_order=(cosi-3 cosi-2 cosi-1)
    science_mode=kubernetes
    science_node=cosi-1
    ;;
  *) usage >&2; exit 2 ;;
esac
shift

host_os=$(uname -s)
case "$host_os:$(uname -m)" in
  Linux:x86_64) workspace=/data01/users/falco/cosi/retest.PsMPfDpZ ;;
  Darwin:arm64|Darwin:x86_64) workspace="$HOME/cosiflow-retest" ;;
  *) die 'Run this script on x86-64 Linux or macOS.' ;;
esac
repo= ghcr_config= recreate=false reuse=false
while (( $# )); do
  case "$1" in
    --recreate-vms) recreate=true; shift ;;
    --reuse-vms) reuse=true; shift ;;
    --workspace|--repo|--ghcr-config)
      [[ -n ${2:-} && $2 != --* ]] || die "Specify a path after $1."
      case "$1" in
        --workspace) workspace=$2 ;;
        --repo) repo=$2 ;;
        --ghcr-config) ghcr_config=$2 ;;
      esac
      shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) die "Unknown argument: $1. See --help." ;;
  esac
done

if "$recreate" && "$reuse"; then
  die 'Choose either --recreate-vms or --reuse-vms.'
fi
(( EUID != 0 )) || die 'Run this script as a regular user.'
[[ -d $workspace ]] || die "Create the private workspace first: $workspace (mode 700)."
workspace=$(cd -- "$workspace" && pwd -P)
case $host_os in
  Darwin) workspace_permissions=$(stat -f '%u:%OLp' "$workspace") ;;
  Linux) workspace_permissions=$(stat -c '%u:%a' -- "$workspace") ;;
esac
[[ $workspace_permissions == "$EUID:700" && -w $workspace ]] ||
  die "The workspace must be owned by the current user, writable, and set to mode 700: $workspace."
# QEMU uses commas to separate machine options.
[[ $workspace != *,* && $workspace != *$'\n'* ]] || die 'The workspace path cannot contain commas or newlines.'
preflight() {
  local cmd capabilities accelerators node number memory
  local -a required=(qemu-img python3 git tar curl ssh ssh-keygen)
  for node in "${nodes[@]}"; do
    number=${node#cosi-}
    [[ ${vm_sizes[number]:-} =~ ^[1-9][0-9]*[[:blank:]]+[1-9][0-9]*$ ]] ||
      die "Invalid vm_sizes entry for $node. Specify two positive integers for GiB of RAM and vCPUs."
  done
  case $host_os in
    Darwin) required+=(hdiutil shasum) ;;
    Linux) required+=(xorriso sha256sum free) ;;
  esac
  for cmd in "${required[@]}"; do
    command -v "$cmd" >/dev/null || die "Required host command not found: $cmd. See --help."
  done
  python3 -c 'import yaml' 2>/dev/null || die 'The active python3 is missing PyYAML. See --help.'
  QEMU_SYSTEM=$(type -P qemu-system-x86_64 || true)
  if [[ $host_os == Linux && -z $QEMU_SYSTEM ]]; then
    QEMU_SYSTEM=$(type -P qemu-kvm || true)
    if [[ -z $QEMU_SYSTEM && -x /usr/libexec/qemu-kvm ]]; then
      QEMU_SYSTEM=/usr/libexec/qemu-kvm
    fi
  fi
  [[ -n $QEMU_SYSTEM ]] || die 'Could not find qemu-system-x86_64 or qemu-kvm.'
  QEMU_IMG=$(type -P qemu-img)
  capabilities=$("$QEMU_SYSTEM" -netdev help 2>&1)
  grep -qw user <<< "$capabilities" || die 'This test requires the QEMU user network backend (SLIRP).'
  if [[ $mode == site ]]; then
    grep -qw stream <<< "$capabilities" || die 'The private K3s network requires the QEMU stream backend.'
  fi
  accelerators=$("$QEMU_SYSTEM" -accel help 2>&1)
  VM_ACCEL=tcg VM_CPU=max
  if [[ $host_os == Linux && -r /dev/kvm && -w /dev/kvm ]] && grep -qw kvm <<< "$accelerators"; then
    VM_ACCEL=kvm VM_CPU=host
  else
    grep -qw tcg <<< "$accelerators" || die 'This test requires QEMU with TCG or access to KVM on Linux.'
  fi
  export QEMU_SYSTEM QEMU_IMG VM_ACCEL VM_CPU
  log "QEMU: $QEMU_SYSTEM ($VM_ACCEL)"
  df -h -- "$workspace"
  if [[ $host_os == Darwin ]]; then
    if memory=$(sysctl -n hw.memsize 2>/dev/null); then
      printf 'Physical memory: %s GiB\n' "$((memory / 1024**3))"
    fi
  else
    free -h
  fi
}

# Both tools read and write the same SHA-256 checksum format.
checksum() {
  case $host_os in
    Darwin) shasum -a 256 "$@" ;;
    Linux) sha256sum "$@" ;;
  esac
}

# Export the run directory and temporary path for helper processes.
use_run() {
  local name
  run=$1
  vm_run=$run
  if [[ -f $run/vm-run ]]; then
    read -r name < "$run/vm-run"
    vm_run="$workspace/$mode/$name"
    [[ $name =~ ^run\.[[:alnum:]]{8}$ && $vm_run != "$run" && -f $vm_run/steps/vms ]] ||
      die "Invalid VM run reference in $run/vm-run."
  fi
  helpers="$run/source/tests/deployment"
  export COSIFLOW_RETEST_DIR="$run" TMPDIR="$run/tmp"
  mkdir -p -- "$TMPDIR" "$run/steps"
}

vm() { COSIFLOW_RETEST_DIR="$vm_run" bash "$vm_run/source/tests/deployment/vms.sh" "$@"; }
guest() { ssh -F "$run/ssh_config" "$@"; }
site_guest() {
  guest cosi-1 'export KUBECONFIG="$HOME/.kube/config" K3S_CONFIG_FILE=/dev/null; '"$1"
}

# The current file points to a run directory. Recreating the VMs leaves the
# previous disks in their original directory.
select_run() {
  local name status previous_run= existing_vm_run=
  mkdir -p -- "$workspace/$mode"
  if [[ -f $workspace/$mode/current ]]; then
    read -r name < "$workspace/$mode/current"
    [[ $name =~ ^run\.[[:alnum:]]{8}$ && -d $workspace/$mode/$name ]] ||
      die "Invalid current run directory: $workspace/$mode/$name."
    use_run "$workspace/$mode/$name"
    if "$reuse"; then
      if [[ ! -f $run/steps/complete ]]; then
        [[ $vm_run != "$run" ]] || die 'Complete the first run before using --reuse-vms.'
        return 0
      fi
      [[ -s $run/evidence.tar.gz && -f $vm_run/steps/vms && -s $vm_run/ssh_config ]] ||
        die 'The completed run must have script-managed VMs and exported evidence.'
      previous_run=$run
      existing_vm_run=$vm_run
    elif "$recreate"; then
      if [[ -f $vm_run/steps/vms ]]; then
        log 'Shutting down the previous VMs to free their SSH ports'
        vm stop "${shutdown_order[@]}"
        status=$(vm status "${nodes[@]}")
        printf '%s\n' "$status"
        if grep -q ' running$' <<< "$status"; then die 'The previous VMs are still running.'; fi
        stop_switch
      fi
    else
      return 0
    fi
    log "Previous results are in $run"
  elif "$reuse"; then
    die 'Complete the first run before using --reuse-vms.'
  fi
  name=$(mktemp -d "$workspace/$mode/run.XXXXXXXX")
  if [[ -n $existing_vm_run ]]; then
    printf '%s\n' "${existing_vm_run##*/}" > "$name/vm-run"
    install -m 600 "$existing_vm_run/ssh_config" "$name/ssh_config"
    if [[ -f $previous_run/ghcr.json ]]; then
      install -m 600 "$previous_run/ghcr.json" "$name/ghcr.json"
    fi
  fi
  use_run "$name"
  printf '%s\n' "${run##*/}" > "$workspace/$mode/current.part"
  mv -f -- "$workspace/$mode/current.part" "$workspace/$mode/current"
}

# Count time spent in interrupted stages. The clock restarts on each invocation
# so the report excludes downtime between invocations.
timed() (
  timing_phase=$1
  timing_started=$SECONDS
  shift
  trap 'printf "%s\t%d\n" "$timing_phase" "$((SECONDS - timing_started))" >> "$run/timings.tsv"' EXIT
  "$@"
)

# Mark a stage complete in steps/ only after the pipeline succeeds.
# With pipefail, tee cannot hide a failure from an SSH command.
step() {
  local name=$1
  shift
  if [[ -f $run/steps/$name ]]; then
    log "Stage already complete: $name"
    return
  fi
  log "Stage: $name"
  timed "$name" "$@" 2>&1 | tee -a "$run/$name.log"
  touch "$run/steps/$name"
}

print_timings() {
  python3 - "$run" <<'PY' | tee "$run/timings.txt"
from collections import defaultdict
from pathlib import Path
import re
import sys

run = Path(sys.argv[1])
elapsed = defaultdict(int)
for line in (run / 'timings.tsv').read_text().splitlines():
    phase, seconds = line.split('\t')
    elapsed[phase] += int(seconds)

# The deployment CLI times FasTP separately from image pulls and the Airflow rollout.
fastp = None
deploy_log = run / 'deploy.log'
if deploy_log.is_file():
    with deploy_log.open(errors='replace') as lines:
        for line in lines:
            match = re.fullmatch(r'RETEST_FASTP_SECONDS=(\d+\.\d+)\s*', line)
            if match:
                fastp = (fastp or 0) + float(match[1])

def total_for(*phases):
    return sum(elapsed[p] for p in phases if p in elapsed) if any(p in elapsed for p in phases) else None

def display(label, seconds):
    if seconds is None:
        duration = 'not measured'
    elif isinstance(seconds, str):
        duration = seconds
    else:
        minutes, seconds = divmod(round(seconds), 60)
        hours, minutes = divmod(minutes, 60)
        duration = f'{hours}h {minutes:02d}m {seconds:02d}s'
    print(f'{label:<29} {duration}')

cosiflow = total_for('source', 'transfer', 'infrastructure', 'deploy', 'health')
if cosiflow is not None and fastp is not None:
    cosiflow = max(0, cosiflow - fastp)
elif 'deploy' in elapsed:
    cosiflow = None

print('Test timings')
display('VM creation', 'VMs reused' if (run / 'vm-run').is_file() else elapsed.get('vms'))
display('VM setup', total_for('boot', 'docker', 'cluster', 'network', 'reset'))
display('COSIflow installation', cosiflow)
display('FasTP installation', fastp)
display('Science DAG execution', elapsed.get('dags'))
display('Total', elapsed.get('total'))
print('The total includes evidence collection and VM shutdown.')
if any(path.name not in elapsed for path in (run / 'steps').iterdir() if path.name != 'complete'):
    print('Partial report: some stages completed before timing data was recorded.')
PY
}

read_site_image() {
  python3 -c '
from pathlib import Path
import re
import sys
import yaml

path = sys.argv[1]
text = sys.stdin.read() if path == "-" else Path(path).read_text()
if path == "-" and not text.strip():
    sys.exit(0)  # An interrupted reset may have already cleared the VM.
try:
    image = yaml.safe_load(text)["application"]["image"]
except (KeyError, TypeError, yaml.YAMLError) as exc:
    raise SystemExit(f"Missing application.image or invalid YAML in {path}.") from exc
if not isinstance(image, str) or not re.fullmatch(
    r"ghcr\.io/(?:[a-z0-9._-]+/)+[a-z0-9._-]+@sha256:[0-9a-f]{64}", image
):
    raise SystemExit(f"application.image in {path} must be a GHCR reference pinned by SHA-256 digest.")
print(image)
' "$1"
}

prepare_source() {
  local script_dir checkout=$repo candidate_ref
  if [[ -z $checkout ]]; then
    script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
    checkout=$(git -C "$script_dir" rev-parse --show-toplevel 2>/dev/null) ||
      checkout="$(dirname -- "$workspace")/cosiflow"
  fi
  candidate_ref=$(git -C "$checkout" rev-parse --verify 'HEAD^{commit}') ||
    die "COSIflow checkout is missing or has no commit: $checkout. Use --repo to specify a checkout."

  # Archive the committed source and site YAML once so a resumed run transfers
  # the same snapshot even if the checkout has moved on.
  git -C "$checkout" archive --format=tar "$candidate_ref" > "$run/candidate.tar.part"
  mv -f -- "$run/candidate.tar.part" "$run/candidate.tar"
  (cd -- "$run" && checksum candidate.tar > candidate.sha256)
  printf '%s\n' "$candidate_ref" > "$run/cosiflow-base-ref.txt"
  mkdir -p -- "$run/source"
  tar -xf "$run/candidate.tar" -C "$run/source"
  read_site_image "$run/source/deployment/examples/site.$science_mode.yaml" > "$run/airflow-image.txt"

  # Adapt the archived deployment helpers. Check each expected snippet so
  # incompatible changes to the helpers are reported during preparation.
  python3 - "$helpers" <<'PY'
from pathlib import Path
import sys

helpers = Path(sys.argv[1])

def edit(name, replacements):
    path = helpers / name
    text = path.read_text()
    for old, new in replacements:
        if text.count(old) != 1:
            raise SystemExit(f"{name}: expected exactly one occurrence of: {old}")
        text = text.replace(old, new, 1)
    path.write_text(text)

# Use the host's QEMU and a private Unix socket for the cluster switch.
# Use the host-specific tools for seed ISO creation and SHA-256 verification.
edit("vms.sh", [
    ('qemu=${QEMU_BIN:-/opt/homebrew/bin}', 'read -r -a vm_numbers <<< "${VM_NODE_NUMBERS:?}"'),
    ('  shasum -a 256 -c image.sha256',
     '  if [[ $(uname -s) == Darwin ]]; then\n'
     '    shasum -a 256 -c image.sha256\n'
     '  else\n'
     '    sha256sum -c image.sha256\n'
     '  fi'),
    ('    for n in 1 2 3 4; do', '    for n in "${vm_numbers[@]}"; do'),
    ('\n  for n in 1 2 3 4; do', '\n  for n in "${vm_numbers[@]}"; do'),
    ('"$qemu/qemu-img"', '"${QEMU_IMG:?}"'),
    ('"$guest/root.qcow2" "${disk}G"', '"$guest/root.qcow2.part" "${disk}G"\n'
     '      mv -f -- "$guest/root.qcow2.part" "$guest/root.qcow2"'),
    ('    hdiutil makehybrid -quiet -iso -joliet -default-volume-name cidata \\\n'
     '      -o "$guest/seed.iso" "$guest/seed"',
     '    if [[ $(uname -s) == Darwin ]]; then\n'
     '      hdiutil makehybrid -quiet -iso -joliet -default-volume-name cidata \\\n'
     '        -o "$guest/seed.part.iso" "$guest/seed"\n'
     '    else\n'
     '      xorriso -as mkisofs -quiet -R -J -V cidata \\\n'
     '        -o "$guest/seed.part.iso" "$guest/seed"\n'
     '    fi\n'
     '    mv -f -- "$guest/seed.part.iso" "$guest/seed.iso"'),
    ('python3 "$helpers/qemu-switch.py" >', 'python3 "$helpers/qemu-switch.py" "$dir/cluster.sock" >'),
    ('Listening on 127.0.0.1:23890', 'Listening on private UNIX socket'),
    ('socket,id=cluster,connect=127.0.0.1:23890',
     'stream,id=cluster,server=off,addr.type=unix,addr.path=$dir/cluster.sock'),
    ('"$qemu/qemu-system-x86_64"', '"${QEMU_SYSTEM:?}"'),
    ('q35,accel=tcg', 'q35,accel=${VM_ACCEL:?}'),
    ('-cpu max', '-cpu "${VM_CPU:?}"'),
    ('    IdentitiesOnly yes', '    IdentitiesOnly yes\n    IdentityAgent none\n    UpdateHostKeys no\n'
     '    ServerAliveInterval 15\n    ServerAliveCountMax 4'),
])
edit("qemu-switch.py", [
    ('import struct', 'import struct\nimport sys'),
    ('HOST = "127.0.0.1"\nPORT = 23890', 'SOCKET = sys.argv[1]'),
    ('asyncio.start_server(connect, HOST, PORT)', 'asyncio.start_unix_server(connect, path=SOCKET)'),
    ('Listening on {HOST}:{PORT}', 'Listening on private UNIX socket'),
])

# Label the namespace so a retry can clean up the interrupted network check.
edit("k3s-check.sh", [
    ('k create namespace "$ns"\ncreated=true',
     'k create namespace "$ns" --dry-run=client -o yaml |\n'
     '  k label --local -f - cosiflow.io/retest-network-check=managed -o yaml |\n'
     '  k create -f -\ncreated=true'),
])

# Pull the published Airflow image by digest. Build the GCN helper in the guest.
edit("deploy-compose.sh", [
    ("    config['deployment']['name'] = 'cosiflow-compose-retest'",
     "    config['deployment']['name'] = 'cosiflow-compose-retest'\n"
     "    config['application']['image'] = os.environ['COMPOSE_IMAGE']"),
    ('./deployment/cosiflowctl build --config "$site"',
     'docker pull "$COMPOSE_IMAGE"\n'
     'docker build -t cosiflow-gcn-client:prototype -f gcn-client/Dockerfile .'),
])
edit("deploy-kubernetes.sh", [
    ('image=cosiflow-kubernetes:retest-20261110', 'image="${K3S_IMAGE:?}"'),
])
path = helpers / 'deploy-kubernetes.sh'
text = path.read_text()
start = text.index('    # Compose is optional:')
end = text.index('    ;;', start)
path.write_text(text[:start] + text[end:])
PY
}

prepare_vms() {
  # Keep the backing image in its run directory so older VM disks remain usable.
  printf '%s  %s\n' "$ubuntu_sha256" "$ubuntu_image" > "$run/image.sha256"
  if [[ ! -f $run/$ubuntu_image ]]; then
    curl -q --fail --silent --show-error --location --retry 3 \
      "$ubuntu_url/$ubuntu_image" -o "$run/$ubuntu_image.part"
    (cd -- "$run" && printf '%s  %s.part\n' "$ubuntu_sha256" "$ubuntu_image" | checksum -c -)
    chmod a-w -- "$run/$ubuntu_image.part"
    mv -f -- "$run/$ubuntu_image.part" "$run/$ubuntu_image"
  fi
  vm prepare
}

# Reused VMs still use the helper from the run that owns their disks.
# Apply the sizing overrides even if that copy predates them.
configure_vm_launcher() {
  python3 - "$vm_run/source/tests/deployment/vms.sh" <<'PY'
from pathlib import Path
import sys

path = Path(sys.argv[1])
original = '  case "$n" in 1|4) memory=10240; cpus=4 ;; 2) memory=5120; cpus=3 ;; esac\n'
configured = original + '''  memory=${RETEST_VM_MEMORY_MIB:-$memory}
  cpus=${RETEST_VM_VCPUS:-$cpus}
'''
text = path.read_text()
if configured not in text:
    if text.count(original) != 1:
        raise SystemExit(f'Could not configure VM resources in {path}.')
    temporary = path.with_suffix('.resources.part')
    temporary.write_text(text.replace(original, configured, 1))
    temporary.chmod(path.stat().st_mode & 0o777)
    temporary.replace(path)
PY
}

start_vms() {
  local node status port number ram_gib vcpus
  # Check that each stopped VM's SSH port is free before starting any VM.
  for node in "${nodes[@]}"; do
    status=$(vm status "$node")
    port=2310${node#cosi-}
    if [[ $status == "$node stopped" ]]; then
      python3 - "$port" <<'PY'
import socket
import sys

port = int(sys.argv[1])
with socket.socket() as listener:
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        listener.bind(('127.0.0.1', port))
        listener.listen(1)
    except OSError as exc:
        raise SystemExit(f'SSH port {port} is unavailable: {exc.strerror}.') from exc
PY
    fi
  done
  configure_vm_launcher
  for node in "${nodes[@]}"; do
    number=${node#cosi-}
    read -r ram_gib vcpus <<< "${vm_sizes[number]}"
    printf '%s next boot: %s GiB RAM, %s vCPUs\n' "$node" "$ram_gib" "$vcpus"
    RETEST_VM_MEMORY_MIB=$((ram_gib * 1024)) RETEST_VM_VCPUS=$vcpus vm start "$node"
  done
  vm wait "${nodes[@]}"
  vm status "${nodes[@]}"
}

stop_switch() {
  local pid command
  [[ -s $vm_run/switch.pid ]] || return 0
  read -r pid < "$vm_run/switch.pid"
  [[ $pid =~ ^[0-9]+$ ]] || return 0
  command=$(ps -ww -p "$pid" -o args= || true)
  # Verify the script and socket before signaling a potentially recycled PID.
  if [[ $command == *"$vm_run/source/tests/deployment/qemu-switch.py $vm_run/cluster.sock"* ]]; then
    kill "$pid"
  fi
}

read_ghcr_login() {
  local config=${ghcr_config:-${DOCKER_CONFIG:-$HOME/.docker}/config.json}
  # Copy only the GHCR credential. The guests and pods cannot use the host's
  # credential helper. Keep the credential out of terminal output and logs.
  python3 - "$config" "$run/ghcr.json" "$ghcr_config" <<'PY'
import json
from pathlib import Path
import sys

source, target = map(Path, sys.argv[1:3])
auths = json.loads(source.read_text()).get('auths', {}) if source.is_file() else {}
auth = next((auths[key]['auth'] for key in ('ghcr.io', 'https://ghcr.io', 'https://ghcr.io/v1/')
             if auths.get(key, {}).get('auth')), None)
if auth:
    temp = target.with_suffix('.part')
    temp.write_text(json.dumps({'auths': {'ghcr.io': {'auth': auth}}}))
    temp.chmod(0o600)
    temp.replace(target)
elif sys.argv[3]:
    raise SystemExit('The file supplied with --ghcr-config must contain auths.ghcr.io.auth.')
elif not target.is_file():
    print('Using anonymous GHCR pulls. Use --ghcr-config for private packages.')
PY
}

send_source() {
  (cd -- "$run" && checksum -c candidate.sha256)
  guest "$science_node" 'umask 077; mkdir -p "$HOME/cosiflow" && tar -xf - -C "$HOME/cosiflow"' \
    < "$run/candidate.tar"
}

install_docker() {
  guest "$science_node" 'bash -s' < "$helpers/install-docker.sh"
  check_docker
}

check_docker() {
  # A fresh SSH login picks up the guest user's Docker group membership.
  guest "$science_node" 'docker info >/dev/null && docker compose version &&
    test "$(id -u):$(id -g)" = 1000:1000'
}

remove_docker_test_images() {
  guest "$science_node" bash -s -- "$science_node" "$@" <<'BASH'
set -euo pipefail
[[ $(hostname -s) == "$1" ]]
shift
docker info >/dev/null
for image in "$@"; do
  if docker image inspect "$image" >/dev/null 2>&1; then
    users=$(docker ps -aq --filter "ancestor=$image")
    if [[ -z $users ]]; then
      docker image rm "$image"
    else
      printf 'Image in use by other containers: %s\n' "$image"
    fi
  fi
done
BASH
}

# Read the previous image from the guest before clearing its site configuration.
# Save the reference so an interrupted reset can still remove the right image.
previous_site_image() {
  if [[ ! -f $run/previous-image.txt ]]; then
    guest "$science_node" bash -s -- "$science_mode" <<'BASH' | read_site_image - > "$run/previous-image.part" || return
set -euo pipefail
site="$HOME/.config/cosiflow-$1/site.yaml"
if [[ -f $site ]]; then cat -- "$site"; fi
BASH
    mv -f -- "$run/previous-image.part" "$run/previous-image.txt" || return
  fi
  cat "$run/previous-image.txt"
}

reset_compose() {
  local previous_image
  previous_image=$(previous_site_image)
  guest cosi-4 'bash -s' <<'BASH'
set -euo pipefail
[[ $(hostname -s) == cosi-4 ]]
project=com.docker.compose.project=cosiflow-compose-retest
running=$(docker ps -q --filter "label=$project")
while IFS= read -r container; do
  if [[ -n $container ]]; then docker stop "$container"; fi
done <<< "$running"
containers=$(docker ps -aq --filter "label=$project")
while IFS= read -r container; do
  if [[ -n $container ]]; then docker rm -v "$container"; fi
done <<< "$containers"
for resource in volume network; do
  names=$(docker "$resource" ls -q --filter "label=$project")
  while IFS= read -r name; do
    if [[ -n $name ]]; then docker "$resource" rm "$name"; fi
  done <<< "$names"
done
sudo rm -rf --one-file-system -- "$HOME/cosiflow" "$HOME/cosiflow-compose-runtime" \
  "$HOME/.config/cosiflow-compose" "$HOME/.venvs/cosiflow-deploy" "$HOME/compose-evidence"
BASH
  remove_docker_test_images "${previous_image:-$deployment_image}" cosiflow-gcn-client:prototype \
    postgres:15 mysql:8.4 mailhog/mailhog:latest
}

wait_reused_cluster() {
  site_guest 'kubectl wait --for=condition=Ready node/cosi-1 node/cosi-2 node/cosi-3 --timeout=300s'
}

reset_site() {
  local node used_images image short previous_image
  local -a test_images=()
  previous_image=$(previous_site_image)
  guest cosi-1 'bash -s' <<'BASH'
set -euo pipefail
[[ $(hostname -s) == cosi-1 ]]
export KUBECONFIG="$HOME/.kube/config" K3S_CONFIG_FILE=/dev/null
[[ $(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}') == https://127.0.0.1:6443 ]]
namespace=cosiflow-distributed-test
shared_volume=cosiflow-acceptance-nfs
shared=/srv/cosiflow-shared
[[ -d $shared && ! -L $shared ]]

# Check volume ownership and reclaim policies before deleting the namespace.
# The local-path provisioner must remove the database data.
volume_rows=$(kubectl get pv --no-headers -o custom-columns='NAME:.metadata.name,NAMESPACE:.spec.claimRef.namespace,CLAIM:.spec.claimRef.name,POLICY:.spec.persistentVolumeReclaimPolicy,SERVER:.spec.nfs.server,PATH:.spec.nfs.path,CLASS:.spec.storageClassName')
db_volumes=()
while read -r name owner claim policy server path storage_class; do
  if [[ $name == "$shared_volume" ]]; then
    [[ $server == 192.168.89.11 && $path == "$shared" &&
       ( $owner == '<none>' || ( $owner == "$namespace" && $claim == cosiflow-shared ) ) ]] || {
      printf 'Unexpected NFS volume: %s\n' "$name" >&2
      exit 1
    }
  elif [[ $owner == "$namespace" ]]; then
    [[ $storage_class == local-path && $policy == Delete &&
       ( $claim == postgres-data || $claim == gcn-mysql-data ) ]] || {
      printf 'Unexpected volume in the test namespace: %s\n' "$name" >&2
      exit 1
    }
    db_volumes+=("pv/$name")
  fi
done <<< "$volume_rows"

kubectl delete namespace "$namespace" --ignore-not-found --timeout=300s
kubectl delete pv "$shared_volume" --ignore-not-found --timeout=300s
if (( ${#db_volumes[@]} )); then
  kubectl wait --for=delete --timeout=300s "${db_volumes[@]}"
fi
sudo find "$shared" -xdev -depth -mindepth 1 -delete
sudo rm -rf --one-file-system -- "$HOME/cosiflow" "$HOME/.config/cosiflow-kubernetes" \
  "$HOME/.venvs/cosiflow-deploy" "$HOME/kubernetes-evidence"
BASH

  remove_docker_test_images cosiflow-gcn-client:prototype
  used_images=$(site_guest 'kubectl get pods -A -o jsonpath="{range .items[*]}{range .spec.initContainers[*]}{.image}{\"\\n\"}{end}{range .spec.containers[*]}{.image}{\"\\n\"}{end}{range .spec.ephemeralContainers[*]}{.image}{\"\\n\"}{end}{end}"')
  for image in "${previous_image:-$deployment_image}" docker.io/library/postgres:15 docker.io/library/mysql:8.4 docker.io/mailhog/mailhog:latest; do
    short=${image#docker.io/}
    short=${short#library/}
    if grep -Fxq -e "$image" -e "$short" -e "${short%:latest}" <<< "$used_images"; then
      log "Image in use by other pods: $image"
    else
      test_images+=("$image")
    fi
  done
  if (( ${#test_images[@]} == 0 )); then return; fi
  for node in "${nodes[@]}"; do
    guest "$node" bash -s -- "$node" "${test_images[@]}" <<'BASH'
set -euo pipefail
[[ $(hostname -s) == "$1" ]]
shift
images=$(sudo k3s ctr -n k8s.io images ls -q)
for image in "$@"; do
  if grep -Fxq -- "$image" <<< "$images"; then
    sudo k3s ctr -n k8s.io images rm "$image"
  fi
done
BASH
  done
}

check_site_network() {
  local leftover
  leftover=$(site_guest 'kubectl get namespaces --field-selector=metadata.name=cosiflow-check \
    -l cosiflow.io/retest-network-check=managed -o name')
  if [[ $leftover == namespace/cosiflow-check ]]; then
    # Save the previous guest logs before removing the network check namespace.
    guest cosi-1 'tar -czf - -C "$HOME" k3s-check' > "$run/network-previous.tar.gz.part"
    mv -f -- "$run/network-previous.tar.gz.part" "$run/network-previous.tar.gz"
    site_guest 'kubectl delete namespaces --field-selector=metadata.name=cosiflow-check \
      -l cosiflow.io/retest-network-check=managed --timeout=180s'
  fi
  bash "$helpers/k3s-network-check.sh" --configure-dns
}

# Send the CLI with timing enabled even when the source transfer is complete.
send_timed_deploy_cli() {
  python3 - "$run/source/deployment/cosiflowctl" <<'PY' | guest "$science_node" 'set -eu
file="$HOME/cosiflow/deployment/cosiflowctl"
temporary=$(mktemp "$file.XXXXXX")
trap "rm -f -- \"\$temporary\"" EXIT
cat > "$temporary"
test -s "$temporary"
chmod --reference="$file" "$temporary"
mv -f -- "$temporary" "$file"'
from pathlib import Path
import sys

text = Path(sys.argv[1]).read_text()
replacements = [
    ('import tempfile\n', 'import tempfile\nimport time\n'),
    ('def deploy(site, out, install):', '''def timed_fastp_install(action, *args):
    started = time.monotonic()
    try:
        return action(*args)
    finally:
        print()
        print(f'RETEST_FASTP_SECONDS={time.monotonic() - started:.3f}', flush=True)


def deploy(site, out, install):'''),
    ('''        for command in compose_commands(site, out, install):
            run(command)''', '''        for command in compose_commands(site, out, install):
            if '/home/gamma/hot_load_module.sh' in command and 'fast-transient-analysis-pipeline' in command:
                timed_fastp_install(run, command)
            else:
                run(command)'''),
    ("            apply_jobs(site, out / 'module-install.json')",
     "            timed_fastp_install(apply_jobs, site, out / 'module-install.json')"),
]
for original, replacement in replacements:
    if text.count(original) != 1:
        raise SystemExit(f'Unexpected candidate CLI. Expected exactly one occurrence of: {original}')
    text = text.replace(original, replacement, 1)
# Validate the patched CLI before sending it to the guest.
compile(text, 'cosiflowctl', 'exec')
sys.stdout.write(text)
PY
}

deploy_compose() {
  if [[ -f $run/ghcr.json ]]; then
    guest cosi-4 'umask 077; mkdir -p "$HOME/.docker" && cat > "$HOME/.docker/config.json"' \
      < "$run/ghcr.json"
  fi
  send_timed_deploy_cli
  guest cosi-4 "COMPOSE_IMAGE=$deployment_image bash -s" < "$helpers/deploy-compose.sh"
}

prepare_site() {
  local node
  for node in cosi-2 cosi-3; do
    guest "$node" 'sudo apt-get update && sudo apt-get install -y nfs-common'
  done
  guest cosi-1 'umask 077; mkdir -p "$HOME/.config/cosiflow-kubernetes" &&
    cat > "$HOME/.config/cosiflow-kubernetes/infrastructure.json"' < "$helpers/infrastructure.json"
  guest cosi-1 'cd "$HOME/cosiflow" &&
    docker build -t cosiflow-gcn-client:prototype -f gcn-client/Dockerfile .'
  guest cosi-1 "K3S_IMAGE=$deployment_image bash -s -- prepare" < "$helpers/deploy-kubernetes.sh"
}

configure_site_login() {
  [[ -f $run/ghcr.json ]] || return 0
  site_guest 'set -o pipefail
    kubectl -n cosiflow-distributed-test create secret generic ghcr-pull \
      --type=kubernetes.io/dockerconfigjson --from-file=.dockerconfigjson=/dev/stdin \
      --dry-run=client -o yaml | kubectl apply -f -' < "$run/ghcr.json"
  guest cosi-1 'bash -s' <<'BASH'
source "$HOME/.venvs/cosiflow-deploy/bin/activate" || exit 1
python - <<'PY'
from pathlib import Path
import yaml

site = Path.home() / '.config/cosiflow-kubernetes/site.yaml'
data = yaml.safe_load(site.read_text())
secrets = data['kubernetes'].setdefault('image_pull_secrets', [])
if 'ghcr-pull' not in secrets:
    secrets.append('ghcr-pull')
    site.write_text(yaml.safe_dump(data, sort_keys=False))
PY
BASH
}

deploy_site() {
  configure_site_login
  send_timed_deploy_cli
  guest cosi-1 "K3S_IMAGE=$deployment_image bash -s -- deploy" < "$helpers/deploy-kubernetes.sh"
}

wait_for_airflow() {
  local attempt health
  for (( attempt=1; attempt<=120; attempt++ )); do
    if [[ $mode == compose ]]; then
      health=$(guest cosi-4 'curl -fsS --max-time 10 http://127.0.0.1:18081/health' 2>/dev/null) || health=
    else
      health=$(site_guest 'ip=$(kubectl --request-timeout=10s -n cosiflow-distributed-test get svc cosiflow-webserver \
        -o jsonpath="{.spec.clusterIP}") && curl -fsS --max-time 10 "http://$ip:8080/health"' 2>/dev/null) || health=
    fi
    if [[ -n $health ]] && python3 -c '
import json, sys
health = json.load(sys.stdin)
sys.exit(not all(health.get(name, {}).get("status") == "healthy"
                 for name in ("scheduler", "metadatabase")))
' <<< "$health"; then
      printf '%s\n' "$health"
      return
    fi
    sleep 5
  done
  die 'Airflow did not become healthy. Check the scheduler and metadatabase before running the DAGs.'
}

science_test() {
  timed health wait_for_airflow
  timed dags guest "$science_node" bash -s -- "$science_mode" <<'BASH'
set -euo pipefail
umask 077
mode=$1
evidence="$HOME/$mode-evidence"
args=()
if [[ -d $evidence ]]; then args=(--resume); fi
if [[ $mode == kubernetes ]]; then
  export KUBECONFIG="$HOME/.kube/config" K3S_CONFIG_FILE=/dev/null
fi
python3 "$HOME/cosiflow/tests/deployment/science.py" "$mode" "$evidence" "${args[@]}"
BASH
}

save_evidence() {
  # Export the science checks, including both DagRun IDs, the product and
  # outbox checks, and worker placement on K3s.
  guest "$science_node" "tar -czf - -C \"\$HOME\" $science_mode-evidence" > "$run/evidence.tar.gz.part"
  tar -xOzf "$run/evidence.tar.gz.part" "$science_mode-evidence/verify.json" > "$run/verify.json.part"
  python3 - "$run/verify.json.part" <<'PY'
import json
from pathlib import Path
import sys

result = json.loads(Path(sys.argv[1]).read_text())
if not result['products'].startswith('/home/gamma/workspace/data/trigger/'):
    raise SystemExit(f"Science products are in an unexpected location: {result['products']}")
PY
  mv -f -- "$run/evidence.tar.gz.part" "$run/evidence.tar.gz"
  mv -f -- "$run/verify.json.part" "$run/verify.json"
  if [[ $mode == site ]]; then
    site_guest 'kubectl get nodes -o wide &&
      kubectl -n cosiflow-distributed-test get deployments,pods,pvc -o wide' > "$run/kubernetes-final.txt"
  fi
}

run_test() {
  export VM_NODE_NUMBERS=${nodes[*]//cosi-/}
  # Leave a failed run available for inspection and resumption.
  trap 'printf "\nTest run interrupted. Evidence and logs: %s\n" "${run:-$workspace}" >&2' ERR
  select_run
  log "Test run: $run"
  if [[ -f $run/steps/complete ]]; then
    log "Test already complete. Evidence: $run/evidence.tar.gz"
    if [[ -f $run/timings.tsv ]]; then print_timings; fi
    return 0
  fi
  timed total run_steps
  log "Test complete. Evidence: $run/evidence.tar.gz"
  print_timings
}

run_steps() {
  step source prepare_source
  [[ -s $run/airflow-image.txt ]] ||
    die 'This run was prepared by an older script. Resume with that version or use --recreate-vms to start a new test.'
  read -r deployment_image < "$run/airflow-image.txt"
  log "Airflow: $deployment_image (commit $(cat "$run/cosiflow-base-ref.txt"))"
  if [[ $run == "$vm_run" ]]; then step vms prepare_vms; fi
  if [[ ! -f $run/steps/evidence ]]; then
    read_ghcr_login
    timed boot start_vms
    printf '%s\n' "${nodes[@]}" > "$run/nodes.txt"
    if [[ $mode == compose ]]; then
      if [[ $run != "$vm_run" ]]; then
        step docker check_docker
        step reset reset_compose
      fi
      step transfer send_source
      if [[ $run == "$vm_run" ]]; then step docker install_docker; fi
      step deploy deploy_compose
    else
      if [[ $run != "$vm_run" ]]; then
        step cluster wait_reused_cluster
        step docker check_docker
        step reset reset_site
      fi
      step transfer send_source
      if [[ $run == "$vm_run" ]]; then step cluster bash "$helpers/k3s-cluster.sh"; fi
      step network check_site_network
      if [[ $run == "$vm_run" ]]; then step docker install_docker; fi
      step infrastructure prepare_site
      step deploy deploy_site
    fi
    step science science_test
    step evidence save_evidence
  fi

  log 'Shutting down the VMs cleanly'
  vm stop "${shutdown_order[@]}"
  vm status "${nodes[@]}" | tee "$run/vm-final-state.txt"
  stop_switch
  touch "$run/steps/complete"
}

preflight
# Allow one active test per workspace. The parent shell holds the lock on
# descriptor 9 and closes it for the background QEMU and switch processes.
(
  python3 -c '
import fcntl
import sys

try:
    fcntl.flock(9, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    sys.exit(f"Another test is running in {sys.argv[1]}.")
' "$workspace"
  run_test 9>&-
) 9>> "$workspace/.retest.lock"
