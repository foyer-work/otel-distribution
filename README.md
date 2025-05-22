# OTel distribution

[`foyer-otel`](otel-collector/) is a minimal OpenTelemetry Collector that accepts logs, metrics, and traces over OTLP/HTTP on a public Cloud Run HTTPS endpoint. The Collector requires a bearer token and exports telemetry to ClickHouse over the private network. The [`nexus` cluster](clickhouse/) has one shard, two `ReplicatedMergeTree` replicas, and three standalone [Keeper nodes](keeper/). Deploy **Keeper → ClickHouse → schema → Collector**.

## Infrastructure

The [infrastructure stack](alchemy.run.ts) and [collector stack](collector.run.ts) pin GCP to `foyer-work/us-west1`. From the repo root, use the Node and pnpm versions pinned in [`mise.toml`](mise.toml), then run `pnpm install --frozen-lockfile`, `pnpm lint`, and `pnpm check`. Use `pnpm fmt` to format.

Configure GCP in your Alchemy profile with a named gcloud login. For noninteractive runs, beta.88 also accepts a service-account JSON key via `GOOGLE_APPLICATION_CREDENTIALS`. Alchemy uses the same credential for resources and the KMS and bucket actions. Enable the required GCP APIs, give the deploy identity resource, service-account attachment, and Merlin encrypt access, and give operators IAP and OS Login access separately.

Both stacks use [`Cloudflare.state()`](https://alchemy.run/state-store/) and must resolve to the same Cloudflare account. Use an Alchemy profile with Cloudflare credentials, or set `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN`. The default Worker is `alchemy-state-store` and is reused if it exists. Initial setup needs permission to manage the Worker and Secrets Store. Pre-bootstrap the store before CI deploys.

1. Run `pnpm exec alchemy deploy --stage prod` to provision the shared resources and all five VMs. Verify `foyer-clickhouse` is available to the project or safely imported first. The VMs have no startup script and their data disks are unformatted.
2. SSH through IAP, for example `gcloud compute ssh ch-keeper-a --project=foyer-work --zone=us-west1-a --tunnel-through-iap`. On each VM, identify `/dev/disk/by-id/google-otel-data`, format it **only if blank**, and mount it at `/var/lib/clickhouse` before installing packages. Use the runbook below to bring up Keeper, verify quorum, configure ClickHouse, and apply the schema. Install the [Ops Agent](https://docs.cloud.google.com/logging/docs/agent/ops-agent/installation) on all five VMs and verify disk metrics are arriving.
3. Provision the Collector's ClickHouse password and matching server digest as shown below, then set the ingest bearer token and follow [Build and deploy the Collector](#4-build-and-deploy-the-collector).

The infrastructure stack creates both HMAC keys and emits **Merlin ciphertext only** under `archiveHmac.keeper` and `archiveHmac.server`. In the matching [`keeper/fnox.toml`](keeper/fnox.toml) or [`clickhouse/fnox.toml`](clickhouse/fnox.toml), copy `accessIdCiphertext` into the `value` of `*_GCS_ACCESS_KEY_ID` and `secretCiphertext` into the `value` of `*_GCS_SECRET_ACCESS_KEY`. Keep `provider = "production"`. This is the same ciphertext format `fnox set` writes.

The underlying HMAC secret remains in Alchemy state. The state Worker uses a key held in Cloudflare Secrets Store to encrypt each resource record and stack output with AES-256-CTR before writing to its Durable Object. This is server-side encryption, so authorized state readers can still recover the secret. Treat the state-store bearer token as sensitive and avoid `state read --reveal`.

Bucket public-access prevention and folder IAM are apply-time actions. Do not add a bucket lifecycle policy for live ClickHouse data.

## VMs and firewall

| Role       | Hosts and zones                                         | Starting size per VM                                                                                     |
| ---------- | ------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| Keeper     | `ch-keeper-a/b/c` in `us-west1-a/b/c`, Raft IDs `1/2/3` | `e2-standard-2` (not shared-core), small `pd-balanced` or `pd-ssd` for coordination files                |
| ClickHouse | `ch-node-a/b` in `us-west1-a/b`, replicas `01/02`       | `n2-highmem-4` (`n2-highmem-8` if queries need it), ~1 TB `pd-balanced` mounted at `/var/lib/clickhouse` |

At ~7.5 TB raw/month and ~10× compression, 30 hot days take ~750 GB **per replica** before merge and growth headroom. Verify compression and free space under load. A 4-vCPU N2 VM [caps zonal PD throughput at ~240 MiB/s](https://docs.cloud.google.com/compute/docs/disks/performance).

Use the private DNS names in the XML (`<host>.<zone>.c.foyer-work.internal`) and verify resolution across all five VMs. The listeners are not configured for TLS. Restrict ingress to private, authorized sources:

| Destination             | TCP    | Allowed sources                                   |
| ----------------------- | ------ | ------------------------------------------------- |
| Keeper client           | `9181` | `ch-node-a` and `ch-node-b` only                  |
| Keeper Raft             | `9234` | The other Keeper VMs only                         |
| ClickHouse native       | `9000` | Collector, Grafana, admins, and the other replica |
| ClickHouse part fetches | `9009` | The other replica                                 |
| ClickHouse HTTP         | `8123` | Trusted HTTP clients only, if needed              |

## Prepare packages and credentials

On Debian/Ubuntu, configure the [ClickHouse APT repository](https://packages.clickhouse.com/) with the `lts` channel. Use the same **26.8 LTS patch** on all five VMs (`26.8.58.3` below); check `apt-cache madison` before installing. If the package starts a service before configuration is in place, stop it and leave ingress closed.

```sh
CH_VERSION=26.8.58.3
# Keeper VMs only
sudo apt-get install "clickhouse-keeper=$CH_VERSION"
sudo apt-mark hold clickhouse-keeper
# ClickHouse VMs only
sudo apt-get install "clickhouse-common-static=$CH_VERSION" "clickhouse-server=$CH_VERSION" "clickhouse-client=$CH_VERSION"
sudo apt-mark hold clickhouse-common-static clickhouse-server clickhouse-client
```

Give each workload Application Default Credentials with `roles/cloudkms.cryptoKeyDecrypter` on `projects/foyer-work/locations/global/keyRings/Merlin/cryptoKeys/production`. The provisioning identity needs `roles/cloudkms.cryptoKeyEncrypter` to write ciphertext and `roles/cloudkms.cryptoKeyDecrypter` to run the digest command below. On VMs, use the attached service account with `cloud-platform` scope and metadata access, not downloaded service-account keys. Allow HTTPS to KMS, GCS, and package mirrors as needed.

Each component has its own fnox file, so no profile flag is needed. On a trusted workstation, populate entries with `fnox -c <component>/fnox.toml set <KEY> --provider production` using the hidden prompt. Use separate GCS HMAC credentials scoped to the corresponding `foyer-clickhouse` prefixes with read/write/list/delete access. The HMAC identity is separate from the VM's KMS identity. Both replicas need the same cluster secret and a separate admin password digest. Encrypt the ingest password under the Merlin production key, then derive the server digest from that exact password:

```sh
fnox -c otel-collector/fnox.toml set CLICKHOUSE_PASSWORD --provider production
fnox -c otel-collector/fnox.toml exec -- sh -c 'printf %s "$CLICKHOUSE_PASSWORD" | openssl dgst -sha256 -r' \
  | awk '{print $1}' \
  | fnox -c clickhouse/fnox.toml set CLICKHOUSE_OTEL_PASSWORD_SHA256_HEX --provider production
```

Before installing the ClickHouse configuration, set a separate password digest for `grafana_reader`. Enter the password that Grafana will use at the hidden Bash prompt.

```bash
read -rs PW && printf %s "$PW" | openssl dgst -sha256 -r | awk '{print $1}' \
  | fnox -c clickhouse/fnox.toml set CLICKHOUSE_GRAFANA_PASSWORD_SHA256_HEX --provider production
unset PW
```

Install fnox `1.52.0` on each VM. After installing the service package, copy only that VM's encrypted file from the deployment checkout and verify decryption as the service user. Set `HOME` to `/var/lib/clickhouse` for this check and in both systemd overrides below. The `clickhouse` user's passwd home is `/dev/null`, which breaks fnox's GCP Application Default Credentials (ADC) lookup. Do not put plaintext credentials or digests in Git, XML, shell arguments, or systemd units.

```sh
mise install fnox@1.52.0
sudo install -m 0755 "$(mise where fnox@1.52.0)/fnox" /usr/local/bin/fnox
# On Keeper. On ClickHouse, use clickhouse/fnox.toml and /etc/clickhouse/fnox.toml.
FNOX_SOURCE=keeper/fnox.toml
FNOX_TARGET=/etc/clickhouse-keeper/fnox.toml
sudo install -o root -g clickhouse -m 0640 "$FNOX_SOURCE" "$FNOX_TARGET"
sudo -u clickhouse env HOME=/var/lib/clickhouse /usr/local/bin/fnox -c "$FNOX_TARGET" --non-interactive check
```

## 1. Bring up Keeper

Keep the vendor `/etc/clickhouse-keeper/keeper_config.xml`. On each Keeper VM, install [`keeper.xml`](keeper/keeper.xml) as `/etc/clickhouse-keeper/keeper_config.d/10-otel.xml` and the matching [node overlay](keeper/keeper-nodes/) as `20-node.xml` in the same directory. Create the fresh local directories with `sudo install -d -o clickhouse -g clickhouse -m 0750 /var/lib/clickhouse/coordination/{logs,snapshots}` (Bash).

Verify the merged `keeper_server.server_id`, per-node GCS endpoints, and `storage_path=/var/lib/clickhouse/coordination`. The shared fragment removes `log_storage_path` and `snapshot_storage_path`: those packaged options override the GCS disk settings if present. The latest log and snapshot files stay local. On an existing cluster, plan any storage migration first; preserve node IDs and state and change one Keeper at a time, maintaining quorum.

Use `sudo systemctl edit clickhouse-keeper` to set `HOME` and replace `ExecStart`. Keep the packaged service user, type, and limits.

```ini
[Service]
Environment=HOME=/var/lib/clickhouse
ExecStart=
ExecStart=/usr/local/bin/fnox -c /etc/clickhouse-keeper/fnox.toml --non-interactive --if-missing error exec --replace -- /usr/bin/clickhouse-keeper --config=/etc/clickhouse-keeper/keeper_config.xml --pid-file=%t/%p/%p.pid
```

After creating the data directories, run `sudo chown -R clickhouse:clickhouse /var/lib/clickhouse` before starting Keeper with `sudo systemctl enable --now clickhouse-keeper`. Check the journal and `clickhouse-keeper-client --host=127.0.0.1 --port=9181 --query='ls /'` on each VM. Verify one leader, two followers, and local/GCS storage health. At least two Keepers must form quorum before starting ClickHouse.

## 2. Bring up ClickHouse

Mount the data disk at `/var/lib/clickhouse` with `clickhouse` ownership. Keep the vendor configs and install these fragments on each replica:

| Source                                                                       | Destination under `/etc/clickhouse-server/` |
| ---------------------------------------------------------------------------- | ------------------------------------------- |
| [`clickhouse/config.xml`](clickhouse/config.xml)                             | `config.d/10-otel.xml`                      |
| Matching [`clickhouse/server-nodes/ch-node-*.xml`](clickhouse/server-nodes/) | `config.d/20-node.xml`                      |
| [`clickhouse/users.xml`](clickhouse/users.xml)                               | `users.d/10-otel.xml`                       |

Verify the merged `nexus` topology, replica macro, and per-node GCS prefix. `default` is loopback-only, `otel` has `SELECT, INSERT` on `otel.*`, and `boarush` administers the cluster. Do not print secret-valued keys when inspecting merged configs.

Use `sudo systemctl edit clickhouse-server` to set `HOME` and replace `ExecStart`.

```ini
[Service]
Environment=HOME=/var/lib/clickhouse
ExecStart=
ExecStart=/usr/local/bin/fnox -c /etc/clickhouse/fnox.toml --non-interactive --if-missing error exec --replace -- /usr/bin/clickhouse-server --config=/etc/clickhouse-server/config.xml --pid-file=%t/%p/%p.pid
```

After creating the data directories on both nodes, run `sudo chown -R clickhouse:clickhouse /var/lib/clickhouse` before starting ClickHouse with `sudo systemctl enable --now clickhouse-server`. Check the journal, connectivity between replicas, and Keeper sessions. Fix credential or storage failures before proceeding.

## 3. Apply the schema

For a **fresh** database, apply [`schema.sql`](clickhouse/schema.sql) once with an administrator; `ON CLUSTER nexus` applies it on both replicas. `IF NOT EXISTS` is not a migration: back up and plan separately for existing tables or a change of storage paths.

```sh
clickhouse-client --host ch-node-a.us-west1-a.c.foyer-work.internal --port 9000 \
  --user boarush --password --enable_json_type=1 --multiquery < clickhouse/schema.sql
```

Check `system.clusters` for one shard and two replicas and `system.replicas` for two active, writable copies of each table. Daily parts, including the trace-ID lookup, move from local disk to GCS at **30 days** and expire at **365 days**. Free space below **10%** can trigger earlier moves. Each replica uses its own GCS prefix, so budget **2×** cold object storage; zero-copy replication is not enabled.

## 4. Build and deploy the Collector

Generate a random ingest token with `openssl rand -hex 32` on a trusted workstation, then enter it at the hidden prompt.

```sh
fnox -c otel-collector/fnox.toml set OTEL_INGEST_TOKEN --provider production
```

Enable the Cloud Build API. The infrastructure stack creates the `otel-collector-build` account, grants it Artifact Registry Writer on `foyer-otel`, and lets it read the dedicated `foyer-work-otel-build-source` bucket and write to Cloud Logging. The submitter needs Cloud Build submission access, `storage.buckets.get` and `storage.objects.create` on the staging bucket, and `iam.serviceAccounts.actAs` on the build account.

From the repo root, submit only `otel-collector/` after populating `CLICKHOUSE_PASSWORD` and `OTEL_INGEST_TOKEN` in its `fnox.toml` with Merlin ciphertext. The build runs in Cloud Build and returns the pushed digest. No local container engine is needed.

```sh
digest=$(gcloud builds submit otel-collector/ \
  --project=foyer-work --region=us-west1 \
  --config=otel-collector/cloudbuild.yaml \
  --gcs-source-staging-dir=gs://foyer-work-otel-build-source/source \
  --suppress-logs --format='value(results.images[0].digest)') &&
  export OTEL_COLLECTOR_IMAGE="us-west1-docker.pkg.dev/foyer-work/foyer-otel/foyer-otel@$digest"
```

After a successful build, set `OTEL_NOTIFICATION_CHANNEL` to `projects/foyer-work/notificationChannels/<id>`. Run `pnpm exec alchemy deploy --config ./collector.run.ts --stage prod` to deploy the Collector by digest and create the five-VM disk alert. Senders use the public Cloud Run HTTPS URL and send `Authorization: Bearer <token>` on every OTLP/HTTP request. No Cloud Run ID token is needed.

fnox injects both secrets at startup using the runtime account. To rotate the ingest token, set a new `OTEL_INGEST_TOKEN` with the same fnox command, rebuild, and redeploy by the new digest. Coordinate updating senders with the rollout.

Keep `create_schema: false`. Verify that the `otel` login can inspect and insert into the prepared schema, then send authenticated OTLP/HTTP logs, traces, and metrics and check both replicas. Test one-replica failover before rollout. The Collector queue is memory-only: pending data does not survive a restart.

## 5. Connect Grafana

The `grafana_reader` login has only `SELECT` on `otel.*` and accepts connections from the `otel-vms` subnet (`10.70.0.0/26`). On an existing cluster, provision its digest as above, then copy `clickhouse/fnox.toml` to `/etc/clickhouse/fnox.toml` and `clickhouse/users.xml` to `/etc/clickhouse-server/users.d/10-otel.xml` on each ClickHouse node. Run `sudo systemctl restart clickhouse-server` one node at a time and verify each replica is healthy before restarting the next.

The stack manages the firewall rules, not the existing Grafana VM. Once the rules are in place, move the VM by hand. Set `GRAFANA_VM` and `GRAFANA_ZONE` to its existing name and zone in `foyer-work/us-west1`. The example uses `nic0`. See [Google Cloud's VM migration guide](https://docs.cloud.google.com/compute/docs/instances/migrating-interfaces-between-networks).

```sh
gcloud compute instances stop "$GRAFANA_VM" --project=foyer-work --zone="$GRAFANA_ZONE" &&
  gcloud compute instances network-interfaces update "$GRAFANA_VM" \
    --project=foyer-work --zone="$GRAFANA_ZONE" --network-interface=nic0 \
    --network=otel-prod --subnetwork=otel-vms &&
  gcloud compute instances add-tags "$GRAFANA_VM" \
    --project=foyer-work --zone="$GRAFANA_ZONE" --tags=otel-grafana &&
  gcloud compute instances start "$GRAFANA_VM" --project=foyer-work --zone="$GRAFANA_ZONE"
```

In the official `grafana-clickhouse-datasource` plugin, choose Native with Secure connection off. Use `ch-node-a.us-west1-a.c.foyer-work.internal` or its internal IP, port `9000`, database `otel`, and user `grafana_reader`. Enter the original password, not its digest. Set Query Timeout to `30` seconds to match the profile's allowed range of `1`–`30` seconds. See the [Grafana datasource configuration guide](https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/configure/).
