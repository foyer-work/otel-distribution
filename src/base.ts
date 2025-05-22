import * as GCP from "@alchemy.run/gcp";
import * as Alchemy from "alchemy";
import * as Output from "alchemy/Output";
import * as Effect from "effect/Effect";

import {
  ArchiveAccess,
  collectorName,
  merlin,
  PrivateBucket,
  project,
  region,
  SealHmac,
} from "./cloud";

export const Base = Effect.gen(function* () {
  const network = yield* GCP.Compute.Network("Vpc", {
    networkName: "otel-prod",
    autoCreateSubnetworks: false,
  });
  const networkPath = Output.interpolate`global/networks/${network.networkName}`;
  const vmSubnet = yield* GCP.Compute.Subnetwork("VmSubnet", {
    subnetworkName: "otel-vms",
    network: networkPath,
    region,
    ipCidrRange: "10.70.0.0/26",
    privateIpGoogleAccess: true,
  });
  const runCidr = "10.70.1.0/24";
  const runSubnet = yield* GCP.Compute.Subnetwork("RunSubnet", {
    subnetworkName: "otel-run",
    network: networkPath,
    region,
    ipCidrRange: runCidr,
    privateIpGoogleAccess: true,
  });
  const vmSubnetPath = Output.interpolate`regions/${region}/subnetworks/${vmSubnet.subnetworkName}`;
  yield* GCP.Compute.Router("Router", {
    routerName: "otel-prod-router",
    region,
    network: networkPath,
    nats: [
      {
        name: "otel-vms-nat",
        natIpAllocateOption: "AUTO_ONLY",
        sourceSubnetworkIpRangesToNat: "LIST_OF_SUBNETWORKS",
        subnetworks: [{ name: vmSubnetPath, sourceIpRangesToNat: ["PRIMARY_IP_RANGE"] }],
      },
    ],
  });

  const keeperTag = "otel-keeper";
  const serverTag = "otel-ch";
  const grafanaTag = "otel-grafana";
  for (const rule of [
    {
      name: "otel-keeper-client",
      sourceTags: [serverTag],
      targetTags: [keeperTag],
      ports: ["9181"],
    },
    { name: "otel-keeper-raft", sourceTags: [keeperTag], targetTags: [keeperTag], ports: ["9234"] },
    {
      name: "otel-ch-replica",
      sourceTags: [serverTag],
      targetTags: [serverTag],
      ports: ["9000", "9009"],
    },
    { name: "otel-ch-from-run", sourceRanges: [runCidr], targetTags: [serverTag], ports: ["9000"] },
    {
      name: "otel-ch-from-grafana",
      sourceTags: [grafanaTag],
      targetTags: [serverTag],
      ports: ["9000"],
    },
    {
      name: "otel-iap-ssh",
      sourceRanges: ["35.235.240.0/20"],
      targetTags: [keeperTag, serverTag, grafanaTag],
      ports: ["22"],
    },
  ]) {
    yield* GCP.Compute.Firewall(rule.name, {
      firewallName: rule.name,
      network: networkPath,
      direction: "INGRESS",
      sourceTags: rule.sourceTags,
      sourceRanges: rule.sourceRanges,
      targetTags: rule.targetTags,
      allowed: [{ protocol: "tcp", ports: rule.ports }],
    });
  }

  const archive = yield* GCP.Storage.Bucket("Archive", {
    bucketName: "foyer-clickhouse",
    location: region,
    uniformBucketLevelAccess: true,
    forceDestroy: false,
  }).pipe(Alchemy.RemovalPolicy.protect());
  const archiveBucket = yield* PrivateBucket("ArchivePrivate", { bucket: archive.bucketName });
  const repository = yield* GCP.ArtifactRegistry.Repository("CollectorRepository", {
    repositoryId: collectorName,
    location: region,
    format: "DOCKER",
  });
  const buildSource = yield* GCP.Storage.Bucket("CollectorBuildSource", {
    bucketName: `${project}-otel-build-source`,
    location: region,
    uniformBucketLevelAccess: true,
  });
  const buildSourceBucket = yield* PrivateBucket("CollectorBuildSourcePrivate", {
    bucket: buildSource.bucketName,
  });
  const builder = yield* GCP.IAM.ServiceAccount("CollectorBuildAccount", {
    accountId: "otel-collector-build",
  });
  const builderMember = Output.interpolate`serviceAccount:${builder.email}`;
  yield* GCP.IAM.Member("CollectorBuildImageWriter", {
    kind: "artifactregistry.repository",
    name: repository.name,
    role: "roles/artifactregistry.writer",
    member: builderMember,
  });
  yield* GCP.IAM.Member("CollectorBuildSourceReader", {
    kind: "storage.bucket",
    name: buildSourceBucket,
    role: "roles/storage.objectViewer",
    member: builderMember,
  });
  yield* GCP.IAM.Member("CollectorBuildLogWriter", {
    kind: "project",
    name: project,
    role: "roles/logging.logWriter",
    member: builderMember,
  });

  const keeper = yield* GCP.IAM.ServiceAccount("KeeperAccount", { accountId: "otel-keeper" });
  const server = yield* GCP.IAM.ServiceAccount("ClickHouseAccount", {
    accountId: "otel-clickhouse",
  });
  const collector = yield* GCP.IAM.ServiceAccount("CollectorAccount", {
    accountId: "otel-collector",
  });
  const keeperArchive = yield* GCP.IAM.ServiceAccount("KeeperArchiveAccount", {
    accountId: "otel-keeper-archive",
  });
  const serverArchive = yield* GCP.IAM.ServiceAccount("ClickHouseArchiveAccount", {
    accountId: "otel-clickhouse-archive",
  });

  const decrypt = (id: string, account: GCP.IAM.ServiceAccount) =>
    GCP.IAM.Member(id, {
      kind: "kms.cryptoKey",
      name: merlin,
      role: "roles/cloudkms.cryptoKeyDecrypter",
      member: Output.interpolate`serviceAccount:${account.email}`,
    });
  const collectorDecrypt = yield* decrypt("CollectorDecrypt", collector);
  const vmIdentity = (id: string, account: GCP.IAM.ServiceAccount) =>
    Effect.gen(function* () {
      yield* decrypt(`${id}Decrypt`, account);
      for (const [suffix, role] of [
        ["LogWriter", "roles/logging.logWriter"],
        ["MetricWriter", "roles/monitoring.metricWriter"],
      ]) {
        yield* GCP.IAM.Member(`${id}${suffix}`, {
          kind: "project",
          name: project,
          role,
          member: Output.interpolate`serviceAccount:${account.email}`,
        });
      }
      return account.email;
    });
  const keeperServiceAccount = yield* vmIdentity("Keeper", keeper);
  const serverServiceAccount = yield* vmIdentity("ClickHouse", server);

  const archiveCredentials = (id: string, account: GCP.IAM.ServiceAccount) =>
    Effect.gen(function* () {
      const key = yield* GCP.Storage.HmacKey(`${id}Hmac`, {
        serviceAccountEmail: account.email,
      }).pipe(Alchemy.RemovalPolicy.protect());
      const ciphertext = yield* SealHmac(`${id}HmacCiphertext`, {
        accessId: key.accessId,
        secret: key.secret,
      });
      return { accessIdCiphertext: ciphertext.accessId, secretCiphertext: ciphertext.secret };
    });

  return {
    networkPath,
    vmSubnetPath,
    archiveBucket,
    keeper: {
      tag: keeperTag,
      serviceAccount: keeperServiceAccount,
      archiveAccount: keeperArchive.email,
      hmac: yield* archiveCredentials("KeeperArchive", keeperArchive),
    },
    server: {
      tag: serverTag,
      serviceAccount: serverServiceAccount,
      archiveAccount: serverArchive.email,
      hmac: yield* archiveCredentials("ClickHouseArchive", serverArchive),
    },
    collector: {
      network: network.networkName,
      subnetwork: runSubnet.subnetworkName,
      serviceAccount: Output.all(collector.email, collectorDecrypt.member).pipe(
        Output.map(([email]) => email),
      ),
    },
  };
});

export type Base = Effect.Success<typeof Base>;

export const VmGroup = (
  base: Base,
  role: Base["keeper"] | Base["server"],
  nodes: ReadonlyArray<{ name: string; zone: string }>,
  machineType: string,
  sizeGb: number,
) =>
  Effect.forEach(nodes, (node) =>
    Effect.gen(function* () {
      const folder = yield* GCP.Storage.Managed(`${node.name}-archive-folder`, {
        bucketName: base.archiveBucket,
        managedFolderName: `${node.name}/`,
      }).pipe(Alchemy.RemovalPolicy.protect());
      yield* ArchiveAccess(`${node.name}-archive-access`, {
        bucket: base.archiveBucket,
        folder: folder.managedFolderName,
        email: role.archiveAccount,
      });

      const disk = yield* GCP.Compute.Disk(`${node.name}-data`, {
        diskName: `${node.name}-data`,
        zone: node.zone,
        type: "pd-balanced",
        sizeGb,
      }).pipe(Alchemy.RemovalPolicy.protect());
      return yield* GCP.Compute.Instance(node.name, {
        instanceName: node.name,
        zone: node.zone,
        machineType,
        sourceImage: "projects/debian-cloud/global/images/family/debian-12",
        bootDiskType: "pd-balanced",
        diskSizeGb: 30,
        network: base.networkPath,
        subnetwork: base.vmSubnetPath,
        associatePublicIp: false,
        tags: [role.tag],
        serviceAccount: role.serviceAccount,
        oauthScopes: ["https://www.googleapis.com/auth/cloud-platform"],
        attachedDisks: [
          {
            source: Output.interpolate`zones/${node.zone}/disks/${disk.diskName}`,
            deviceName: "otel-data",
          },
        ],
        deletionProtection: true,
        metadata: {
          vmDnsSetting: "ZonalOnly",
          "enable-oslogin": "TRUE",
          "block-project-ssh-keys": "TRUE",
        },
      }).pipe(Alchemy.RemovalPolicy.protect());
    }),
  );
