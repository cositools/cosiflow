# COSIflow deployment retest with QEMU

[`test-vms-deployment.sh`](test-vms-deployment.sh) runs the same GeD/DC4
acceptance on AlmaLinux 9 and macOS. The guests use Ubuntu 26.04.1 `amd64`.
Use `compose` for `cosi-4`, or `site` for the three-node K3s cluster
(`cosi-1` to `cosi-3`). Either mode can run independently.

## Install host prerequisites

- **AlmaLinux 9 x86-64:** install QEMU, `qemu-img`, `xorriso` and PyYAML if
  needed (`sudo dnf install qemu-kvm qemu-img xorriso python3-pyyaml`). The
  script uses KVM when your account can access `/dev/kvm` and QEMU supports it.
- **macOS:** install QEMU and Python (`brew install qemu python`). The script
  uses macOS `hdiutil` and QEMU's TCG emulation for the `amd64` guests. It works
  on Apple Silicon without an `arm64` build of the COSIflow images.

Run the test as a regular user with Git, curl and OpenSSH available. Allow
10 GiB of guest RAM for Compose or 19 GiB for K3s, plus memory for the host.
The disks grow on demand up to 110 GiB each for `cosi-1` and `cosi-4`, and
60 GiB each for `cosi-2` and `cosi-3`. The VM SSH ports are 23101–23104 on
host loopback. K3s also uses a Unix socket in the workspace.

## Clone and run

```bash
git clone https://github.com/cositools/cosiflow.git
cd cosiflow
# Check out the branch or release to test.

# Choose a private directory on the host filesystem with enough free space.
workspace="$HOME/cosiflow-retest"
mkdir -p -m 700 "$workspace"
```

On macOS, install PyYAML in the workspace and activate it in the shell that
will run the script:

```bash
python3 -m venv "$workspace/venv"
source "$workspace/venv/bin/activate"
python3 -m pip install --no-cache-dir PyYAML
```

The same commands run the chosen mode on either host:

```bash
bash tests/deployment/test-vms-deployment.sh compose --workspace "$workspace"
bash tests/deployment/test-vms-deployment.sh site --workspace "$workspace"
```

Each new attempt uses the committed `HEAD` and the Airflow digest from the
corresponding `deployment/examples/site.*.yaml`. The script transfers the source
and pulls the image automatically. For a private GHCR package, it reads the
GHCR entry in the local Docker config or accepts `--ghcr-config FILE` with
that entry under `auths`. The GCN schema helper is built inside the guest.

For an existing cluster, use the [site deployment instructions](../../deployment/README.md#test-3-isolated-kubernetes-installation).

## Results and retries

The script waits for Airflow's scheduler and metadatabase to become healthy,
then runs `init_pipelines` and `cosidag_GeD`. A successful attempt produces
`verify.json`, `evidence.tar.gz` and `timings.txt` in the printed attempt
path. It records the source commit and Airflow digest, checks GeD products
and the local GCN outbox with zero delivery attempts, and records the worker
placement on K3s. The script shuts down the VMs after success.

- Rerun the same command after an interruption to resume that attempt.
  Check the phase logs in its directory. If SSH never became available,
  check `cosi-*/serial.log` in the VM directory.
- Add `--recreate-vms` for a new attempt with clean VMs. The previous
  disks and evidence remain in the workspace.
- Use `--reuse-vms` after a successful run to keep Ubuntu and the VM
  setup. This clears the deployment and its test data, including the
  PostgreSQL and MySQL databases, inside the reused test VMs.
- If a K3s install or init Job times out, inspect the named Job and its logs.
  When a still-running Job completes, rerun the same command to continue.
  The [site deployment instructions](../../deployment/README.md#test-3-isolated-kubernetes-installation)
  cover failed Job recovery.

Run `bash tests/deployment/test-vms-deployment.sh --help` for all options.
