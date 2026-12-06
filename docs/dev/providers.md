# Provider acquisition

This reference is for maintainers changing provider acquisition; authors start with [the guide](../launcher.md).

```text
provisioner (Executor + PostgresJournal + BucketStorage)
  │  1. seal Outbox(packet, Work.resources, grants, StorageDelivery) in Postgres sessions.outbox (<= 4 MiB)
  │  2. Startup.prepare(): mint one-time session join token, sign package + bootstrap.log URLs
  │  3. provider API create(Boot.env: ETUDE_SERVER_URL, ETUDE_JOIN_TOKEN, ETUDE_GUARDIAN, ...)
  ▼
rented machine (stdlib-only bootstrap.py)
  │  4. start independent deadline guardian (handshake) → SSH (RunPod) → ensure uv → install client
  │  5. spawn `etude machine join --ephemeral` (ETUDE_SERVER_URL + ETUDE_JOIN_TOKEN in env)
  │       ├── POST /api/machines/join ──▶ Web (in-memory MachineCredential, pinned to machine)
  │       ├── PUT /api/machines/{name} ⇄ Web (MachineHardware + SessionReport + outbox digest ⇄ changed Outbox)
  │       ├── local Courier (SESSION/.storage/outbox.json) ⇄ S3/R2 (sources, restore, checkpoints, out/, outputs/, attempts/<id>.json)
  │       └── isolated `etude worker DIRECTORY` (BLAS hints + ETUDE_ALLOCATED_*) ──▶ Web (POST /api/attempts, POST /api/files)
  │  6. outbox.finish=True → final delivery + final heartbeat (ended=True) → join exits 0
  │  7. bootstrap.py publishes final bootstrap.log (CLOSED) and calls delete_self() in finally
  ▼
provisioner confirms provider absence (confirm_ended) → revokes ephemeral key & burns unused join tokens
```

## Rented machines

```sh
etude storage add west --bucket BUCKET --prefix etude/launch --provider s3 --region us-west-2
etude provider set runpod --kind runpod --storage west
etude ondemand add l4 --provider runpod --gpu "NVIDIA L4" \
    --vcpus 6 --memory-gb 48 --disk-gb 40 --max 1 --max-usd-per-hour 0.80
etude launch job.py --rent l4
```

For Vast.ai, supply `VAST_API_KEY` to `etude server provisioner` (RunPod uses
`RUNPOD_API_KEY`). Etude connects to Vast over TLS 1.3 at
`https://cloud.vast.ai/` (`console.vast.ai` accepts only TLS 1.2). Register an
SSH public key in the Vast account before renting. Use the same experiment file
and storage, with an explicit provider:

```sh
etude provider set vast --kind vast --storage west
etude ondemand add rtx4090 --provider vast --gpu "RTX 4090" \
    --vcpus 4 --memory-gb 16 --disk-gb 40 --max 1 --max-usd-per-hour 0.80
etude availability rtx4090
etude launch job.py --rent rtx4090 --quote
etude launch job.py --rent rtx4090
etude wait
etude fetch RUN checkpoint.pt out
```

The equivalent Python path uses the thin HTTP client against Etude Server:

<!-- implementation-reference -->
```python
from decimal import Decimal

from etude.launch.client import default, launch, wait
from etude.launch.records import MachineTemplate, OnDemand, Provider
from etude.spec import Job

client = default()
client.set_provider(Provider(name="vast", kind="vast", registry="", storage="west"))
client.add_ondemand(
    OnDemand(
        name="rtx4090",
        template=MachineTemplate(provider="vast", gpu="RTX 4090", disk_gb=40),
        max_machines=1,
        max_usd_per_hour=Decimal("0.80"),
    )
)
job = Job(command="./train.sh", repo=".", max_hours=0.5, max_usd=Decimal("0.50"))
runs = launch(job.runs(1, 2), rent="rtx4090")
print(wait(*runs))
```

Vast selects verified Linux amd64 offers with the requested GPU count
(`--gpu-count`, default 1) and
free upload **and** download: Vast's on-demand offers, or its interruptible
ones for a [`--spot`](#spot) on-demand. Its quoted hourly rate includes the requested disk
(default 40 GB); offers with metered transfer are excluded because an arbitrary
job's traffic cannot be bounded from its runtime alone. `--data-center US` means
a country code for Vast; RunPod uses its data center IDs. Public images are
supported; a custom image must contain Python 3.12. There is no cross-provider
fallback. No compatible offer leaves queued work waiting.

The scheduler retains the selected offer and instance receipt in the session
folder. Creation is sent once; uncertain replies reconcile by the session label
across inventory pages. Destruction requires that retained ownership and matching
provider identity. Vast's daily aggregates can change and supply no settled-through watermark.
They never become a `Bill`; rental cost remains estimated until authoritative
coverage is available. No unused charge-reporting endpoint is retained beside
that acquisition and billing path.

Vast's `CONTAINER_API_KEY` and `CONTAINER_ID` start a standard-library guardian
before any client download or install. The account key is never sent to the
instance. Completion, cancellation and bootstrap failure delete the instance;
caller loss leaves the guardian active until the rental deadline. Stopping an
instance alone does not stop storage billing. A host that never boots or a provider
API outage can delay deletion: the rental quote is not a provider-enforced total
cost guarantee and excludes charges from external storage services. Keep the
scheduler's loop running to reconcile uncertain creation and deletion. Inspect SSH via
Vast's instance **Connect** tab.

### Lium

```text
# Inject LIUM_API_KEY into the launcher's environment through your secret store.
$ export LIUM_SSH_PUBLIC_KEY="$(cat ~/.ssh/id_ed25519.pub)"
$ etude provider set lium --kind lium --storage west
$ etude ondemand add lium-4090 --provider lium --gpu "RTX 4090" --gpu-count 1 \
    --vcpus 6 --memory-gb 48 --disk-gb 60 --max 1 --max-usd-per-hour 0.80 \
    --data-center US
$ etude availability lium-4090
lium-4090  RTX 4090 with at least 23 vCPUs, 111 GB at $0.46/hour (ceiling $0.80)  available  0 of 1 in use  rentable now  asked 2026-12-03 01:35:39 UTC
$ etude launch job.py --rent lium-4090 --quote
$ etude launch job.py --rent lium-4090
$ etude wait
$ etude fetch RUN checkpoint.pt out
```

Use a funded Lium account with `read` and `rent` permissions.
Set `LIUM_SSH_PUBLIC_KEY` on `etude server provisioner` to an Ed25519 or ECDSA
public key. Etude refuses `ssh-rsa` before writing session intent or renting.
Keep the private SSH key in the provisioner's OpenSSH agent or configuration.
Because Lium exposes no SSH host key for ephemeral pods, Etude bootstraps Lium
pods trust-on-first-use (`StrictHostKeyChecking=accept-new`) with a private
per-session `known_hosts` file under the session directory. Bootstrap opens a
fresh SSH connection with agent forwarding disabled and uses the remaining
startup or rental allowance for the SSH command. The first connection trusts
the pod's key, so the one-time session join token and signed package/log links
go to whoever answers at the address Lium returned (`intent.json` stores zero
secrets or signed URLs in S3). If SSH bootstrap fails, Etude retries until the startup or rental
deadline and retains a sanitized stderr excerpt from `ssh` in the diagnostic
(`Lium SSH bootstrap failed: ...`). Configuration, availability and retained
status reads need no provider keys; rental creation and offer refresh use
`etude server provisioner`'s credentials.

<!-- implementation-reference -->
```python
from decimal import Decimal

from etude.launch.client import default
from etude.launch.records import MachineTemplate, OnDemand, Provider

launcher = default()
launcher.set_provider(Provider(name="lium", kind="lium", registry="", storage="west"))
launcher.add_ondemand(
    OnDemand(
        name="rtx5090",
        template=MachineTemplate(provider="lium", gpu="RTX 5090", gpu_count=1),
        max_machines=1,
        max_usd_per_hour=Decimal("0.80"),
    )
)
```

Lium selects **secure** nodes (**spot** nodes for a [`--spot`](#spot)
on-demand, never a mix), respects the node's minimum rental count,
and quotes matching nodes cheapest-first, stopping at the first node that fits.
Public feed resources describe the whole node; Etude uses the
[allocation quote](https://lium.io/api/openapi.json) for CPU, RAM and disk
allocated to that GPU count. When a node caps disk per pod, Etude checks the
smaller of `local_volume_gb` and `storage_gb` against `--disk-gb`. When a node
cannot cap disk per pod (both fields `null`), Etude admits it if the node's
reported `disk_free_gb` scaled by its allocation `share` meets `--disk-gb`, and
leaves `disk_gb` unset on the offered hardware record. `--data-center US` selects
a country code. Missing or malformed required fields raise an unavailable error
naming the offending field paths (such as
`Lium reply is missing valid required fields: allocation.local_volume_gb`)
without echoing raw provider values; they never read as empty stock. Backups are
explicitly disabled and no separate volume is created, so there is no ongoing
Lium storage or volume-egress charge in this path. Journal bucket charges remain
separate.

Hourly admission includes Lium's one-cent-per-GPU price-change tolerance. The
startup reserve is the on-demand's `startup_seconds` when set and 30 minutes
otherwise (`etude ondemand startup NAME --seconds SECONDS`). Rental budgets
reserve whole hours for the initial `termination_hours` timer. With
the 30-minute startup reserve, a job up to 30 minutes (`max_hours=0.5`) reserves
1 hour, while a 40-minute job crosses into 2 hours of `max_usd` headroom (for
example, $0.92 at a quoted $0.46/hour). When `max_hours` is omitted, `max_usd`
pays for boot too and rounds down to whole hours at the quoted rate (capped by
the storage grant window); a budget below one hour is refused before staging
(`max_usd 1.00 does not cover one hour at $1.52/hour (rental reserves whole hours)`).
Lium bills by the second. The scheduler
rechecks stock, allocation and price before sending one create.

Etude supplies its public pinned image through a Dockerfile, then bootstraps over
SSH after RUNNING and acknowledged exact scheduled removal. Custom public images
need Python 3.12 and OpenSSH support. The boot environment (`ETUDE_SERVER_URL`,
one-time `ETUDE_JOIN_TOKEN`, `ETUDE_GUARDIAN`, and signed package/bootstrap-log
links) travels over SSH; `LIUM_API_KEY` never goes to the pod, and `intent.json`
stores no secrets or signed URLs. The client and job keep separate environments.

Lium shutdown is **best effort**. Creation includes a whole-hour timer from boot;
the scheduler immediately schedules the absolute rental deadline and verifies
readback. A local standard-library watchdog starts before client installation and
stops bootstrap/work at the deadline. Unlike the machine timers of RunPod, Vast,
EC2 and Lambda, it cannot delete the pod or end billing: Lium exposes no documented pod-scoped
self-deletion key. Completion, failure and cancellation rely on the scheduler's deletion;
without its loop, on the provider timer. Boot delays, the gap before exact
scheduling, and undocumented removal processing delays can exceed the reservation.
Keep the scheduler's loop running for reconciliation and cleanup retries. Optional
per-key spending caps on your Lium account add protection; Etude never
changes account settings.

Deletion is complete only after confirmed absence. The provider's ledger statement
survives pod deletion; Etude reports actual costs only through its validated
`billed_until` watermark. A settled final removal also establishes zero compute
charges afterward. Missing or contradictory accounting stays estimated. A pod
removed before any charge has no statement, so its cost stays an estimate.
Lium sends timestamps without a zone; Etude reads them as UTC.
A live check on 2026-11-17 completed start → GPU job → explicit terminate →
confirmed absent on an RTX 4090. The job's retained `etude logs` output showed
`nvidia-smi`, driver 595.84, CUDA 13.2 and 24,564 MiB GPU memory. The machine
listed as `deleted` at about $0.10 (part billed, part estimated), and the final
account inventory was empty. That pod needed about fourteen minutes to reach
`RUNNING`.

Boot time depends on the node. In live QA, two unpinned launches selected the
same node and reached their rental deadlines before boot. Etude confirmed
deletion in both cases. On 2026-12-03, with `--data-center US` as configured
above, `etude launch --rent lium-4090` reached `RUNNING` in about seven minutes,
trained, delivered its output and deleted the pod for about $0.06. During
startup, `etude logs --run RUN` shows Lium's phase:

```text
2026-12-03T01:35:53+00:00 session=49ec83af8749 machine readiness: Lium pod PENDING: connecting to node
2026-12-03T01:42:18+00:00 session=49ec83af8749 machine readiness: Lium pod PENDING: starting container
2026-12-03T01:42:32+00:00 session=49ec83af8749 machine readiness: Lium pod PENDING: configuring ssh
```

#### A pod Etude made is always deletable

A pod whose description Etude cannot read is still a machine it holds, and
`terminate` deletes it:

```text
$ etude machines
rtx4090-7b0c01e641d4  rtx4090  starting, rented until 2026-11-17 17:01 UTC, ~$0.01
$ etude terminate rtx4090-7b0c01e641d4
$ etude machines --all
rtx4090-7b0c01e641d4  rtx4090  deleted, rented, ended 2026-11-17 16:04 UTC, ~$0.01
```

Without an SSH address, the scheduler requests deletion at the earlier of the
rental deadline and any explicit startup cutoff. Runs that never start end
`lost`; a retry can select the same node. Before cleanup, look in
`etude logs --run RUN` for the readiness diagnostic and any invalid field
paths.

Etude keeps two things about a pod, and only the first is needed to own it:

| | Read from | Needed for |
| --- | --- | --- |
| Identity: the pod id | the create reply, else the pod named for the session in `GET pods` | recording the machine, `terminate`, deletion at a deadline |
| Facts: address, price, GPU count, node, creation time | `GET pods/{id}` | bootstrap, verifying what was rented, the bill |

The id is written to the session's `receipt.json` as soon as it is known,
before any facts are read; the facts join it when they first parse. Deleting a
pod sends one `DELETE` and reads its status until Lium answers that it is
absent. Neither step reads the pod's facts, and with a kept id neither lists
the account's pods. A pod on the wrong node, GPU count or price is deleted
without starting work.

A create whose reply was lost is looked up by session name and never sent
again. While no pod of that name exists, nothing is assumed, and `terminate`
says when the question closes:

```text
$ etude terminate rtx4090-7b0c01e641d4
etude: Lium create has no pod yet; settles as nothing rented after 2026-11-17 18:01 UTC
```

That time is the rental's deadline plus the whole hour of Lium's own removal
timer: past it, Lium has removed anything the create could have made. The next
pass or `terminate` then records that nothing was rented, the rental stops
accruing, and `etude machines --all` shows
`unavailable, nothing rented 2026-11-17 18:01 UTC`. A pod that does appear by
name before then is recorded and deleted like any other.

### AWS EC2

```text
$ etude storage add west --bucket BUCKET --prefix etude/launch --provider s3 --region us-west-2
$ etude provider set aws --kind ec2 --storage west
$ etude ondemand add l4 --provider aws --gpu L4 --max 1 --max-usd-per-hour 0.90
$ etude availability l4
l4  g6.xlarge: L4 with at least 4 vCPUs, 16 GB at $0.8226/hour (ceiling $0.90)  available  0 of 1 in use  rentable now  asked 2026-11-17 19:02:11 UTC
$ etude limit set job --max-usd 2
$ etude launch job.py --rent l4
$ etude wait
$ etude machines --all
l4-41840a01c3b1  l4  deleted, g6.xlarge: L4 with at least 4 vCPUs, 16 GB, rented, ended 2026-11-17 19:31 UTC, ~$0.31
```

EC2 uses the same [AWS credential resolver](../tracking.md#storage)
(`etude.aws.Credentials`) that S3 storage reads: environment keys, active AWS
profile, environment web identity, or EC2 IMDSv2.
Etude reads static profile keys and runs `credential_process` directly.
AWS CLI v2 supplies SSO, IAM role and web-identity credentials.
One identity then needs the bucket and these actions:

| Action | Used for |
| --- | --- |
| `ec2:DescribeInstanceTypes`, `pricing:GetProducts`, `ec2:DescribeSpotPriceHistory` | what would be rented, and its price |
| `servicequotas:GetServiceQuota` | whether the account may run it |
| `ssm:GetParameter` on `/aws/service/deeplearning/ami/*` | the host image |
| `ec2:DescribeInstanceTypeOfferings` | types offered in a requested zone |
| `ec2:RunInstances`, `ec2:CreateTags` | renting |
| `ec2:DescribeInstances`, `ec2:DescribeVolumes`, `ec2:TerminateInstances` | finding and deleting what was rented |

EC2 uses the service-linked role `AWSServiceRoleForEC2Spot`. If the role
is absent, the first spot request needs permission to create it. Links and
forms signed with temporary keys stop working when those keys expire, even if
the launcher has since refreshed them. The launcher can still delete the
machine with current credentials.

`--gpu` is AWS's GPU name (`L4`, `A10G`, `T4`, `L40S`). You do not name an
instance type: Etude rents the cheapest x86_64 type with exactly `--gpu-count`
of that GPU and at least `--vcpus` and `--memory-gb`, and `availability` shows
which. `--data-center` is a region (`us-west-2`) or one zone (`us-west-2b`);
omitted, it is the region of the on-demand's S3 storage, where transfer to the
bucket is free. An on-demand on R2 storage must name it. Only GPU templates
rent from EC2.

The quote is read from AWS, never from a table in Etude: the instance, its
disk (75 GB for the host image plus `--disk-gb`, default 40) and its public
address. It excludes transfer to a bucket outside the region. EC2 bills arrive
a day late, so `machines` shows the estimate at the quote (`~`).

`not rentable now` carries AWS's reason. New accounts often have a zero quota:

```text
$ etude availability l4-spot
l4-spot  none available: AWS quota 'All G and VT Spot Instance Requests' is 0 vCPUs; g6.xlarge needs 4  0 of 1 in use  not rentable now  asked 2026-11-17 19:02:14 UTC
```

Raise it in the AWS console under Service Quotas; the standard-price quota is
`Running On-Demand G and VT instances`.

The instance boots AWS's GPU base image (NVIDIA driver and Docker) in the
default VPC using its existing default security group. Etude supplies no key
pair or instance role and opens no ports. The host runs
the on-demand's image as a container with every GPU. `--image` therefore means
what it means on the other providers. There is no SSH access; read `etude logs`.

**Deletion.** The instance is made so that powering off terminates it and
deletes its disk. The launcher confirms termination and the removal of tagged
volumes before reporting deletion. If the launch receipt is more than five
minutes old, empty session-tag listings for both instances and volumes confirm
deletion. A fresh or missing receipt leaves an empty listing unconfirmed before
the rental deadline. When the launcher notices a spot reclaim late, its cost
estimate uses the quoted rate through the time it noticed the loss.

The host schedules power-off for the rental deadline before fetching the signed,
digest-checked boot script with `curl --tlsv1.3`. The bucket script carries the
guardian, not the join token or storage links. Those capabilities go directly
in EC2 user data and are inherited by the container. The boot script's URL
expires at the startup deadline. The host also powers off when the worker
exits. The scheduler can terminate the instance by its
`etude-session` tag as the third path, and `RunInstances` carries the session
id (with the zone, for a request that names one) as its idempotency token, so a
lost reply never rents a second instance.
To check an account by hand:

```sh
aws ec2 describe-instances --filters Name=tag-key,Values=etude-session \
    Name=instance-state-name,Values=pending,running,stopping,stopped
```

### Lambda Cloud

```text
$ etude provider set lambda --kind lambda --storage west
$ etude ondemand add a10 --provider lambda --gpu "A10 (24 GB PCIe)" --max 1 --max-usd-per-hour 1.50
$ etude availability a10
a10  gpu_1x_a10: A10 (24 GB PCIe) with at least 30 vCPUs, 200 GB at $1.29/hour (ceiling $1.50)  available  0 of 1 in use  rentable now  asked 2026-11-17 19:10:52 UTC
$ etude limit set job --max-usd 2
$ etude launch job.py --rent a10
```

The launcher needs two keys, and refuses to ask or rent while either is unset:

| Variable | What it is | Where it goes |
| --- | --- | --- |
| `LAMBDA_API_KEY` | your account key | the launcher only |
| `LAMBDA_TERMINATE_KEY` | a key that can read and terminate instances, and launch nothing | every rented machine |

Lambda has no machine lifetime setting, so each machine terminates itself
through Lambda's API, and needs a key to do it. Make that key once. These
calls change your Lambda account; Etude never does.

```sh
api=https://cloud.lambda.ai/api/v1
auth="Authorization: Bearer $LAMBDA_API_KEY"
json="Content-Type: application/json"

curl -s -H "$auth" $api/roles        # note the ids of instance-terminate and instance-reader
curl -s -H "$auth" $api/workspaces   # note your workspace's id

curl -s -H "$auth" -H "$json" $api/identities \
    -d '{"identity_type": "service", "display_name": "etude-guardian"}'   # note its id
curl -fsS -H "$auth" -H "$json" $api/workspaces/WORKSPACE_ID/memberships \
    -d '{"member_id":"IDENTITY_ID","role_ids":["TERMINATE_ROLE_ID","READER_ROLE_ID"]}'
# Pipe the one-time secret directly into Doppler.
set -o pipefail
curl -fsS -H "$auth" -H "$json" $api/identities/IDENTITY_ID/api-keys \
    -d '{"name":"etude-guardian"}' | jq -er .data.api_key | \
    doppler secrets set LAMBDA_TERMINATE_KEY --silent
```

Supply both role IDs when creating the membership. Omitting them assigns
Workspace Member, which can launch machines. If the key expires, its expiry
must follow the rental deadline.

That key reaches the machine. It can read and terminate every instance in its
workspace, so scope it to `instance-terminate` and `instance-reader` and give
Etude a workspace of its own when the account is shared with other work. The
key travels in Lambda `user_data` to root-only host tmpfs
(`/run/etude-lambda-auth`); it is not written to the bucket, and the job
container receives it neither in its environment nor through a mount. Whether
the container can read `user_data` from Lambda's instance metadata is
unverified.

`--gpu` is Lambda's description of the GPU, quoted, as its instance types list
it. A name Lambda does not use is answered with the ones it does:

```text
$ etude availability a10
a10  none available: Lambda has no GPU named 'A10'; it names: A10 (24 GB PCIe), A100 (40 GB SXM4), H100 (80 GB SXM5), ...  0 of 1 in use  not rentable now  asked 2026-11-17 19:10:40 UTC
```

Etude rents the cheapest instance type with that GPU, `--gpu-count` of them
and at least `--vcpus` and `--memory-gb`. `--data-center` is a Lambda region
(`us-west-1`); omitted, any region that reports capacity. Lambda's price is per
instance type and includes its disk, so `--disk-gb` is not applied. Lambda rents at one
price: a `--spot` on-demand is never rentable. Only GPU templates rent from Lambda.

The instance boots Lambda Stack and runs the on-demand's image as a container
with every GPU. The launch names one SSH key because Lambda requires it:
`LAMBDA_SSH_KEY_NAME`, or the account's first key by name. Add one to the
account before renting; `ssh ubuntu@IP` then reaches the host.

On the A10 proof host, `nvidia-smi` reported driver 570.148.08. A job using
PyTorch with CUDA 13.2 needed NVIDIA's `cuda-compat-13-2` libraries on its
`LD_LIBRARY_PATH`. Choose the compatibility package for the job's CUDA
runtime and the host driver. [NVIDIA compatibility matrix](https://docs.nvidia.com/deploy/cuda-compatibility/latest/forward-compatibility.html)

**Deletion.** Before downloading the container, the host arms a systemd timer
for the rental deadline. The timer reads the host's cloud-init instance UUID,
removes its hyphens to obtain the Lambda API ID, and calls the terminate
endpoint with `LAMBDA_TERMINATE_KEY`. It makes the same call when
the worker exits, retrying until Lambda accepts it. The scheduler's loop
terminates by the instance ID, recovering it by name (`etude-SESSION`) if
the launch reply was lost. A
terminate key that is wrong or expired leaves only that third path. Lambda's
launch call has no idempotency token: a lost reply is looked up by name and
never sent twice. Lambda reports no per-machine bill, so cost stays the
estimate at the listed price.

### Google Colab

```sh
# Authenticate once (writes ~/.config/gcloud/application_default_credentials.json):
gcloud auth application-default login \
    --scopes=openid,https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/userinfo.email,https://www.googleapis.com/auth/colaboratory

etude provider set colab --kind colab --storage r2 --usd-per-unit 0.10
etude ondemand add colab-l4 --provider colab --gpu L4 --max 1 --max-usd-per-hour 0.30
etude availability colab-l4
etude launch job.py --rent colab-l4 --quote
etude launch job.py --rent colab-l4
etude wait
```

The provisioner (`etude-sdk[server]`, which includes `websockets` for Colab)
looks for Google OAuth2 credentials in this order:

1. A bearer token in `COLAB_ACCESS_TOKEN`.
2. Authorized-user JSON in `COLAB_OAUTH_TOKEN`, then the file named by `COLAB_OAUTH_TOKEN_FILE`.
3. `$ETUDE_HOME/colab-token.json` (normally `~/.etude/colab-token.json`), then
   `~/.config/colab-cli/token.json`, then `~/.config/gcloud/application_default_credentials.json`.

On macOS, you can export an existing `colab-cli` Keychain token once:

```sh
umask 077 && security find-generic-password -s google-colab-cli -a oauth_token -w > ~/.etude/colab-token.json
```

The provisioner keeps the OAuth credentials. The runtime receives the boot
environment (`ETUDE_SERVER_URL`, one-time `ETUDE_JOIN_TOKEN`, `ETUDE_GUARDIAN`,
and signed package/bootstrap-log links) over the HTTPS runtime proxy. Etude
submits the kernel request silently, without broadcasting the cell input or
saving it in history, and waits for the kernel's busy status. See the
[Jupyter messaging protocol](https://jupyter-client.readthedocs.io/en/stable/messaging.html#execute).

`intent.json` stores no secrets or signed URLs. Configuring the account and its
on-demands works offline.

Omit `--gpu` for a CPU runtime, or choose one `T4`, `L4`, `G4`, `A100` or
`H100`. A request above 16 GB selects High-RAM where available. Colab chooses
the image, region, vCPUs and disk. Etude rejects custom values, spot requests
and unsupported GPUs when you configure the on-demand.

Colab meters Compute Units (CU). With the default conversion of $0/CU, a
subscription allotment adds $0 to a job's budget. Set `--usd-per-unit` to
value the units in dollars. Availability shows the balance and active
assignment count. At a positive conversion, quotes leave the dollar cost
unknown until assignment.

Etude estimates CU/hour from the change in account consumption when the
assignment count increases by one. Before sending work, Etude unassigns a
runtime above the hourly ceiling and limits each attempt to the time it can
fund. Status and machine listings show estimated CU and converted dollars.
Concurrent assignments or a lagged read can leave CU/hour unknown. On a priced
account, status then reports `CU rate unobserved: max_usd not enforced`.

As on other rental providers ([Dollar-only jobs](../launcher.md#dollar-only-jobs)),
Colab jobs (`TrainingJob` and `EvalJob`) may omit `max_hours` when `max_usd` is
set:

```python
from decimal import Decimal

import etude


def training_jobs() -> tuple[etude.TrainingJob, ...]:
    return (
        etude.TrainingJob(
            name="base",
            train=train,
            config=Config(),
            seeds=(0, 1),
            max_usd=Decimal("2.00"),
        ),
    )
```

```text
$ uv run etude ondemands
colab-l4  L4 on colab; up to 1 at once under $0.30/hour; safeguards: provider lifetime, launcher cleanup; records in r2
$ uv run etude launch exp.py --rent colab-l4
exp: state from r2://YOUR_BUCKET/etude/launch: 0 training runs, 0 eval runs
exp/base@0  new, running
exp/base@1  new, queued
$ uv run etude status exp/base@0
exp/base@0  base  running, steps 400, ~1.20 CU (~$0.12), machine colab-l4-41840a01c3b1 (L4), 1 of 3 attempts used
```

On a `$0/CU` account, `max_usd` is still required and the CU balance limits
renting; a new rental lasts up to the storage grant window (7 days on R2, 36
hours on S3). At a positive `--usd-per-unit`, `max_usd` shortens the attempt
once the CU rate is observed. If the rental window or Colab's runtime lifetime
ends a dollar-only run with dollars remaining, it spends one of `max_attempts`
(default 3) and resumes from its checkpoint on a new rental while attempts
remain. For a job with `max_hours`, a deadline stop records the
attempt's binding limit (`out_of_time` or `over_budget`), including time
consumed by provisioning. Automatic rentals retire when the queue drains, while
a hand-rented VM (`etude rent colab-l4 --hours 24 --max-usd 2`) stays until its
deadline or `etude terminate`. Owned pools still require `max_hours`.

A stable notebook hash lets Etude recover a lost assignment reply by session
ID. A Jupyter cell starts the worker and watchdog in a child process group and
stays busy while they run. To end the rental, the scheduler unassigns the
endpoint and confirms it has disappeared from the account's assignments.
`etude ondemands` lists `safeguards: provider lifetime, launcher cleanup` for
Colab. The watchdog stops work at its deadline. Only the scheduler can
unassign the endpoint, so an unattended VM stays assigned until a loop resumes
or Colab reclaims it (typically within 12–24 hours).

### Spot

```sh
etude ondemand add l4-spot --provider aws --gpu L4 --spot --max 1 --max-usd-per-hour 0.70
etude ondemand add rtx4090-spot --provider vast --gpu "RTX 4090" --spot --max 1 --max-usd-per-hour 0.30
etude availability l4-spot       # ... at $0.6510/hour, spot (ceiling $0.70) ...
etude launch job.py --rent l4-spot
```

`--spot` (`MachineTemplate(spot=True)`) is a fact of the on-demand; listings
mark it `spot`. To offer both prices, add two on-demands. Without it an
on-demand rents at the provider's standard price.

| Provider | A `--spot` on-demand rents | Quote, the most it can cost per hour | When the machine is taken back |
| --- | --- | --- | --- |
| EC2 | a one-time spot instance | the cheapest permitted zone's spot price plus 10%, never above the standard price; plus disk and address | terminated by AWS |
| Vast | an interruptible instance at the offer's minimum bid | that bid plus storage | paused by Vast, still billing storage; Etude destroys it |
| Lium | a `spot` node | its listed price plus Lium's tolerance | removed by Lium |
| RunPod | nothing: `Etude rents no spot machines from RunPod` | | |
| Lambda | nothing: `Etude rents no spot machines from Lambda` | | |

On EC2 the compute portion of the quote is sent as the instance's maximum
price. When a zone refuses for capacity, Etude asks the next zone whose current
spot price that maximum covers, cheapest first, before reporting the refusal. If the spot market rises past it, AWS takes the machine back. The 10% is
headroom for that: over a week of us-west-2 L4 prices the spot price moved
about four times a day, within that range. The on-demand's `--max-usd-per-hour`
applies to the quote as always. Spot has its own AWS quota (`All G and VT Spot
Instance Requests`), and thin spot stock is refused at create like any other
[capacity refusal](launcher.md#ownership-and-failure-behavior).

A spot machine lost under a running attempt is retried on a new machine from
the latest delivered save, as any lost machine is, and
[does not spend `max_attempts`](launcher.md#the-run-promise). EC2 gives two
minutes' notice before taking a machine back; Etude does not act on it. There
is no fallback from spot to the standard price.

### CPU machines

A template without `--gpu` rents RunPod CPU pods: the cheapest secure-cloud CPU
flavor with at least `--vcpus` (rounded up to a power of two, RunPod's sizes)
and `--memory-gb`, priced per vCPU and capped like a GPU pod. CPU pods boot the
same default image. Their disk defaults to 40 GB, or 10 GB per vCPU when smaller.
On a CPU pod `os.cpu_count()` reports the host's CPUs; size worker pools from
`len(os.sched_getaffinity(0))`.

### Availability, quotes and limits

```sh
etude ondemand add cpu --provider runpod --vcpus 8 --memory-gb 16 --max 2 --max-usd-per-hour 0.40
etude availability cpu
etude limit set job --max-usd 1
etude launch job.py --rent cpu --quote
etude launch job.py --rent cpu     # rents up to the on-demand's 2 machines
```

`availability` is a read of the on-demand's cached offer stored on Etude Server
(refreshed by `etude server provisioner`): it makes one HTTP request with no
provider call behind it, prints what would be rented, the price and ceiling, how
many of the on-demand's machines are in use and when the provider answered
(`offer_observed_at`). When the provider had nothing to rent, the line
reads `none available: REASON` in the provider's terms (stock, quota, no spot
machines, or a GPU name it does not use) and names no price. `rentable now` is
the provider's cached stock signal, not a reservation: the create can still be
refused, and is then [a refusal](launcher.md#ownership-and-failure-behavior)
carrying the provider's reason. `--quote` dry-runs first-wave placement against
the cached offer and prints one line per run: an owned or already rented machine
it would use, or the hardware it would rent and that window's planned rental
cost. It then prints the planned
first-wave rental cost and the jobs' rental budget for the whole launch.
These amounts assume timely deletion at the quoted rate, not a guaranteed
total bill; provider delays can exceed the budget and external storage is excluded. It
records nothing and rents nothing; without capacity it fails as launch would.

Free existing machines are used before renting another. With `--pool` and
`--rent` together, runs spill onto rented machines when owned ones are busy.
Change automatic renting with `etude ondemand max l4 2`; `etude ondemand max l4 0`
allows only machines rented by hand.
A zero limit still permits an explicit `rent`; a positive limit bounds
concurrent rented windows. Lowering the limit leaves current windows intact.
The limit and ceiling belong to the on-demand, so every launch that names it shares them.

### Rental startup

Rented machines default to `runpod/base:2.1.1-ubuntu2604`, with Ubuntu 26.04,
Python 3.12, `uv`, OpenSSL 3.5 and OpenSSH 10.2. Jobs install PyTorch and other
framework dependencies via `uv` or pin a framework image with `--image` or
`etude ondemand image`. The digest is pinned in
[`STOCK_IMAGE`](../../src/etude/launch/records.py).

Custom images need Python 3.12 on `PATH`. When `uv` is absent, boot fetches `uv` 0.8.22 for Linux
`x86_64` and verifies its SHA-256
`741ff1f5742c5a4a25d2f829e8395355e43f7a5ae2ebc6368e9ae2df0efb69cf`
before installing it. The guardian starts before either download.

Every S3/R2 storage request (tracking, reports, sync, launcher, workers and
guardians), Etude's AWS STS call, provider API, log publication and Colab WebSocket
requires TLS 1.3 (`etude.tls`). Provider API calls never follow redirects.
Host `curl` calls on EC2 and Lambda pass
`--tlsv1.3`. OpenSSL 3.5 offers hybrid `X25519MLKEM768` by default,
and the group that the handshake selects depends on both peers. Etude uses
the OpenSSL linked to the launcher or worker's Python.
[OpenSSL 3.5 release notes](https://openssl-library.org/news/openssl-3.5-notes/)

Signed storage links and grants given to a rented machine expire by the
rental deadline. S3 session policies enforce the cutoff even when STS issues
longer-lived credentials. For R2, Etude requests the remaining lifetime in seconds,
with a minimum of one second. EC2's host boot link expires at the earlier of the startup
and rental deadlines. If Colab shortens a rental on assignment, the worker
stops at the new deadline. Previously issued links and grants keep their expiry.

To expire old startup files, use a dedicated bucket or a literal prefix whose entire
contents can expire after your retention window, including any run outputs and
session logs under it. On versioned S3 buckets, expire noncurrent versions as well.
[S3 lifecycle rules](https://docs.aws.amazon.com/AmazonS3/latest/userguide/intro-lifecycle-rules.html),
[R2 lifecycle rules](https://developers.cloudflare.com/r2/buckets/object-lifecycles/),
[R2 temporary credentials](https://developers.cloudflare.com/api/resources/r2/subresources/temporary_credentials/methods/create/)

Before getting an offer or acquiring a machine, the provisioner requires a
non-loopback HTTPS `ETUDE_SERVER_URL` reachable by the rental. This does not
prevent reconciliation or deletion of existing rentals. To dispatch work, it
stages `StorageDelivery`, seals the `Outbox` into Postgres `sessions.outbox`
(refusing heartbeat replies that would exceed 4 MiB), and starts the provider's
boot path.
`Startup.prepare()` stores the private client package in the on-demand's
storage under `PREFIX/programs/DIGEST.zip` once per digest, signs
`ETUDE_PACKAGE_URL` and `ETUDE_BOOTSTRAP_LOG_URL`
(`PREFIX/sessions/SESSION/out/bootstrap.log`), mints a single-use
session-scoped join token expiring at `rental_startup_deadline`, and places
`ETUDE_SERVER_URL`, `ETUDE_JOIN_TOKEN`, `ETUDE_GUARDIAN`, `ETUDE_PACKAGE_URL` and
`ETUDE_BOOTSTRAP_LOG_URL` in `Boot.env`. On Vast, the `lzma`-compressed `ETUDE_BOOT`
environment stays under Vast's 32,000-byte `env` limit and 4,048-byte `onstart`
limit even when both signed URLs carry ~2 KB AWS session tokens.
A retry leaves earlier tokens valid in case the first bootstrap already
started. The first successful exchange records admission and consumes all
outstanding tokens for that session. Lium and Colab then recover a lost boot
reply without minting another token or starting the bootstrap again.

Stdlib-only `bootstrap.py` starts the independent deadline guardian (waiting
for its handshake marker), starts key-only OpenSSH on RunPod, ensures `uv`,
fetches and digest-checks `ETUDE_PACKAGE_URL`, installs with `uv sync --frozen`
into `~/.etude/programs/DIGEST/.venv`, and runs
`python -m etude machine join --ephemeral` (passing `ETUDE_SERVER_URL` and
`ETUDE_JOIN_TOKEN` via environment variables, never argv). The guardian and
bootstrap retain provider deletion keys. Only bootstrap uses the signed package
and log links. Neither the installer nor its build processes inherit those
credentials or the join token. Etude is never fetched by package name from an
index. `etude machine join --ephemeral`
exchanges the join token at `POST /api/machines/join` for an in-memory
machine-scoped HMAC-SHA384 key. It retries transport failures and HTTP 5xx
only within the remaining startup and rental allowance. Then it pulls its
`Outbox` from `PUT /api/machines/{name}`, runs a local `Courier` process for
S3/R2 data-plane delivery, and spawns `etude worker DIRECTORY` in an isolated child
process with `ETUDE_SERVER_*`, `ETUDE_JOIN_TOKEN`, `ETUDE_GUARDIAN`,
`ETUDE_PACKAGE_URL` and `ETUDE_BOOTSTRAP_LOG_URL` stripped. The client and each
job use separate environments. RunPod/Vast start commands, Lium's SSH start and
the EC2/Lambda host script carry or fetch the same small standard-library
bootstrap; no Etude files need to be present in the image. The bootstrap log
captures the rental courier's diagnostics with the join console. When
`etude machine join --ephemeral` exits, `bootstrap.py` publishes final
`bootstrap.log` (`CLOSED`). RunPod and Vast then request self-deletion.
The provisioner gives the bootstrap log a bounded chance to arrive before
requesting normal deletion. Explicit termination and the rental deadline do
not wait for logs. Web stops accepting the rental's machine key at the paid
deadline. On `confirm_ended` or `record_refusal`, the provisioner revokes the key
and consumes any unused session join tokens in the same transaction.

An on-demand's `--image` or `etude ondemand image` selects a user's own pinned image for
training dependencies installed ahead of time. It must meet the same Python
and uv requirements and needs nothing of Etude. For RunPod, `--registry` supplies a
provider pull credential for a user's private image. The stock image needs no
registry credential.

To inspect a new RunPod rental over SSH, add your public key (for example, the contents
of `~/.ssh/id_ed25519.pub`) to your RunPod account's SSH keys before renting.
Open the pod's **Connect** tab and copy its **SSH over exposed TCP** command:

```sh
ssh root@POD_IP -p MAPPED_PORT -i ~/.ssh/id_ed25519
```

Etude requests `startSsh` and exposes `22/tcp`; RunPod supplies the account's
public keys as `PUBLIC_KEY`, using the account context of `RUNPOD_API_KEY`.
For a team, register each person's public key in that team's RunPod credentials;
each person keeps their private key. No separate Etude key setting is needed. Boot starts
key-only OpenSSH after the guardian and before downloading the client, so SSH
can help inspect installation problems. Boot generates and serves a single
Ed25519 host key (`ssh-keygen -t ed25519 -f /etc/ssh/ssh_host_ed25519_key -N ''`)
rather than generating RSA or ECDSA host keys. Etude does not override
`KexAlgorithms` on SSH clients or servers; hybrid post-quantum key exchange
preference comes from OpenSSH defaults (OpenSSH 9.0+ prefers
`sntrup761x25519`, 10.0+ prefers `mlkem768x25519`, and the stock image ships
10.2). Custom images need `ssh-keygen` and
`/usr/sbin/sshd` installed. `etude logs` reports missing keys and SSH startup
failures in the bootstrap log while the worker continues starting. Etude reads
the account's public keys once at boot. The rental deadline also ends SSH access.

Owned machines and existing rental windows come first. A rented machine
always needs storage. A launch with `--pool` and `--rent` can still use its
owned hosts when the on-demand has no storage; waiting runs report missing
storage when renting is needed.
A rental made by hand starts itself with an empty outbox:

```sh
etude rent l4 --hours 0.5 --max-usd 0.40
etude launch job.py --rent l4
etude machines
etude terminate MACHINE
```

`etude machines` is the one list of machines held now. Each shows its state:
`starting`, `available`, `unavailable` (expired or its pool off) or `deleted`.
Each owned machine shows its pool, its
committed cost and its expiry (or that it never expires). Each rented machine
shows its on-demand, the hardware the provider was asked for (a GPU type with the minimum vCPUs
and memory its host must have, or a CPU flavor and its exact vCPUs), the end of its window and its cost; `etude status` names it beside the
run's machine. `etude machines --all` adds rented
machines whose window has ended, so late bills stay visible, and machines that were
asked for and never rented (`unavailable, nothing rented DATE TIME UTC`). `terminate` takes
the machine's name. `etude pools` shows each pool's machines and `etude ondemands` each
on-demand's template, budget, machines and safeguards; both mark the default.

A rental made by hand starts with no runs and stays until its deadline or
termination. All rentals pull waiting runs that fit their remaining time from
`PUT /api/machines/{name}`. For a rental made for queued work, the provisioner
sets `outbox.finish = True` once the work is delivered and no waiting run fits.
The courier finishes uploads, then Web retains the host's final session report
and clears the outbox. The join exits so bootstrap can close `bootstrap.log`.
`etude wait` returns after the provisioner confirms provider deletion and
revokes the machine key.

The provisioner needs its provider's keys and the storage's credentials (from
[AWS credential sources](../tracking.md#storage) or `R2_*` environment
variables) from the configured secret manager. Account keys stay outside
Postgres. Outboxes seal only the scoped grants and links a session needs. An
on-demand takes its provider's storage when added and keeps it. To change
storage, add another name. `ondemand image` affects future machines.

`--data-center` is the provider's own name for a place:

| Provider | `--data-center` | Omitted |
| --- | --- | --- |
| RunPod | a data center id | RunPod places the machine |
| Vast, Lium | a country code (`US`) | anywhere |
| EC2 | a region or zone (`us-west-2`, `us-west-2b`) | the S3 storage's region |
| Lambda | a region (`us-west-1`) | any region with capacity |

### Several runs on one machine

```sh
etude ondemand add l40s --provider runpod --gpu "NVIDIA L40S" \
    --usable-vram-gb 40 --usable-ram-gb 60 --usable-vcpus 12 \
    --max 2 --max-usd-per-hour 1.20
etude launch sweep.py --rent l40s --quote
```

Machines pack concurrent runs by `(vram_gb, ram_gb, vcpus, exclusive)` vector
from each job's `Resources`. Each run has its
own attempt folder, outputs, log, delivery and per-attempt thread in
`etude worker`. `--max` counts machines.

**Capacity sources.** `effective_capacity` resolves each usable dimension in
order: explicit `--usable-vram-gb` / `--usable-ram-gb` / `--usable-vcpus` on
the pool or on-demand (capped per dimension by raw observed hardware once the
host reports), else observed `MachineHardware` from the host's heartbeat
(applying 5% VRAM and 10% RAM headroom), else the provider's `Offer` hardware
(5% VRAM and 10% RAM headroom). `GPU.vram_gb` carries per-GPU memory in GiB
(matching `MachineGPU.memory_gb`, multiplied by `count` for machine total).
RunPod converts advertised `memoryInGb` from decimal GB to GiB. EC2 reads
`gpuInfo/totalGpuMemoryInMiB / 1024 / count` and treats that nominal rating as
decimal GB before converting it to GiB. Both give a conservative lower bound
for pre-boot placement, so usable VRAM can grow on the first heartbeat. For
example, RunPod advertises the L4 at 24 GB, while AWS lists about 22 GiB per L4.
[RunPod GPU catalog](https://www.runpod.io/gpu-models),
[EC2 GPU specifications](https://docs.aws.amazon.com/ec2/latest/instancetypes/ac.html).

Vast uses measured `gpu_ram / 1024`. Colab offers omit VRAM, so an unconfigured
Colab template allocates its pre-boot run `exclusive=True` (weight `1`) and
co-packs later placements once the runtime's heartbeat populates
`machines.hardware`.

**Admission and packing.** Both new rentals and live sessions pack in queue
order with first fit (skipping runs that do not fit). Live sessions are sorted
tightest-fit first (highest dominant utilization) so emptier rentals drain and
retire. For runs with `max_hours`, a new rental covers the startup reserve plus
the longest placed attempt. For dollar-only runs (`max_hours=None`), `max_usd`
pays for boot too. `shared_limits` sizes both timed and dollar-only runs
together from each candidate's `PlaceBudget` alongside co-placed runs and held
places. It prices each candidate's startup reserve plus whole seconds of work
against time and dollar caps up to the storage grant window. On live placement
(`shorten_timed=True`), a timed run whose remaining `max_usd` covers less than
its remaining `max_hours` (plus startup reserve and any whole-hour reservation
on a new rental) at the shared rate is shortened to what those dollars buy
(`over_budget`); on `--quote` (`shorten_timed=False`), timed runs hold their
full `max_hours` and are refused if their weighted share exceeds `max_usd`. The
reserve uses the on-demand's `startup_seconds` when set and the provider
default otherwise (30 minutes on Lium, 15 minutes on other providers).
Providers such as Lium reserve whole hours. Etude spreads that reservation over
the base window and splits each interval by the dominant-resource weights of
the runs holding places (`weight = max(vram/cap_vram, ram/cap_ram,
vcpus/cap_vcpus)`, `1` for exclusive). Each run must fund at least one second
of work (and its full share in `--quote`). Etude checks unfunded runs before
runs that outlast a live rental's remaining window: an unfunded run is recorded
and dropped by worst `dollars / weight` (or worst shortfall in `--quote`),
releasing its vector so later candidates can pack; a timed run whose funded
work still exceeds a live rental's remaining window is dropped without marking
it unfunded so shorter runs can pack or `_plan` can rent a fresh machine
(`rented machine has too little time remaining`). Oversized requests exceeding
explicit capacity fail fast at admission/quote (`409`); requests exceeding
offer/observed capacity block placement (`PlacementWait(blocked=True)`) without
renting. After placement, waiting runs can extend the rental window using
dominant resource load (`sum(weight * seconds)`). The quote includes that
extension in its first-wave total.

**Accounting.** A place starts at placement or machine claim, whichever is
later. It lasts through the attempt's time limit while any attempt remains
active, bounded by session end and rental deadline. When the machine empties,
all places end. Each occupied interval contributes its cost once, split across
the distinct runs holding places in proportion to each `RunAttempt.cost_weight`
(`occupied_intervals` and `billing_hours`), conserving 100% of the bill. On
initially unquoted rentals such as Colab, `_record_price` reprices pending
attempts by `price * weight / total_weight`. A retry on the same machine counts
once. A resume on another machine must still fund its projected share on the
first.

A run that finishes early keeps paying its weighted share while peers continue,
including when their dollar caps fund the rental together. Its peers can use
their admitted hours if setup stays within the allowance and the provider bills
at the quoted rate. Run and experiment budgets use these shares. The
`shared by K runs` status counts peak concurrent active runs. For queued runs
(both timed and dollar-only) joining a live priced rental, `tick` loads the
session's held places and sizes each attempt by the weighted share it can
afford alongside those places and the other runs joining in that tick;
dollar-only runs cap at the remaining rental window, while timed runs whose
funded work exceeds the remaining window skip that machine. See the
[mixed-size quote example](../launcher.md#sharing-a-machine).

A group of compatible eval jobs is one run whose `resources` are shared across
the group (eval jobs with different `resources` run in separate groups). Each
group has its own pool of eval workers, each with its own model cache. For
non-exclusive runs, the worker exports BLAS thread hints (`OMP_NUM_THREADS`,
etc., overridable by `job.environment`) and Etude-owned `ETUDE_ALLOCATED_*`
variables; the eval pool clamps its CPU and host RAM budgets to
`ETUDE_ALLOCATED_VCPUS` and `ETUDE_ALLOCATED_RAM_GB` when set. See
[worker sizing](../evaluation.md#workers-and-routing).
