import * as kms from "@distilled.cloud/gcp/cloudkms_v1";
import * as storage from "@distilled.cloud/gcp/storage_v1";
import { Action, Stage } from "alchemy";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";

export const project = "foyer-work";
export const region = "us-west1";
export const collectorName = "foyer-otel";
export const merlin = `projects/${project}/locations/global/keyRings/Merlin/cryptoKeys/production`;
const archiveRole = "roles/storage.objectUser";

class ProvisioningError extends Data.TaggedError("ProvisioningError")<{
  readonly step: "kms" | "bucket" | "hmac";
  readonly message: string;
}> {}

export const assertProduction = Effect.gen(function* () {
  const stage = yield* Stage;
  if (stage !== "prod") {
    return yield* Effect.die(new Error("Use --stage prod."));
  }
});

function encrypt(bytes: Uint8Array) {
  return kms
    .encryptProjectsLocationsKeyRingsCryptoKeys({
      name: merlin,
      plaintext: Redacted.make(Buffer.from(bytes).toString("base64")),
    })
    .pipe(
      Effect.flatMap(({ ciphertext }) =>
        ciphertext
          ? Effect.succeed(ciphertext)
          : Effect.fail(
              new ProvisioningError({ step: "kms", message: "Cloud KMS returned no ciphertext." }),
            ),
      ),
    );
}

// These two fields are not modeled by the beta.88 Bucket and IAM.Member resources.
export const PrivateBucket = Action(
  "EnforceBucketPublicAccessPrevention",
  Effect.fn(function* ({ bucket }: { bucket: string }) {
    const current = yield* storage.getBuckets({ bucket });
    if (current.lifecycle?.rule?.length) {
      return yield* new ProvisioningError({
        step: "bucket",
        message: `Review and remove the existing lifecycle rules on ${bucket} before proceeding.`,
      });
    }
    if (current.iamConfiguration?.publicAccessPrevention !== "enforced") {
      const updated = yield* storage.patchBuckets({
        bucket,
        ifMetagenerationMatch: current.metageneration,
        iamConfiguration: {
          publicAccessPrevention: "enforced",
          uniformBucketLevelAccess: { enabled: true },
        },
      });
      if (updated.iamConfiguration?.publicAccessPrevention !== "enforced") {
        return yield* new ProvisioningError({
          step: "bucket",
          message: `Public access prevention was not confirmed on ${bucket}.`,
        });
      }
    }
    return bucket;
  }),
);

export const ArchiveAccess = Action(
  "GrantArchiveFolderAccess",
  Effect.fn(function* ({
    bucket,
    folder,
    email,
  }: {
    bucket: string;
    folder: string;
    email: string;
  }) {
    const target = { bucket, managedFolder: folder };
    const principal = `serviceAccount:${email}`;
    const ensure = Effect.gen(function* () {
      const policy = yield* storage.getIamPolicyManagedFolders({
        ...target,
        optionsRequestedPolicyVersion: 3,
      });
      const bindings = [...(policy.bindings ?? [])];
      const index = bindings.findIndex(
        (binding) => binding.role === archiveRole && !binding.condition,
      );
      const binding = bindings[index];
      if (binding?.members?.includes(principal)) return;
      const next = { role: archiveRole, members: [...(binding?.members ?? []), principal] };
      if (index < 0) bindings.push(next);
      else bindings[index] = next;
      yield* storage.setIamPolicyManagedFolders({
        ...target,
        version: policy.version,
        etag: policy.etag,
        bindings,
      });
    });
    yield* ensure.pipe(
      Effect.retry({
        times: 4,
        while: (e) => ["Conflict", "PreconditionFailed", "Aborted"].includes(e._tag),
      }),
    );
    return folder;
  }),
);

export const SealHmac = Action(
  "EncryptArchiveHmacForFnox",
  Effect.fn(function* ({
    accessId,
    secret,
  }: {
    accessId: string;
    secret: Redacted.Redacted<string> | undefined;
  }) {
    if (!secret) {
      return yield* new ProvisioningError({
        step: "hmac",
        message: "Alchemy no longer has this HMAC secret. Rotate the key before continuing.",
      });
    }
    // fnox 1.52's gcp-kms provider expects the standard-base64 Cloud KMS ciphertext.
    return yield* Effect.all(
      {
        accessId: encrypt(Buffer.from(accessId)),
        secret: encrypt(Buffer.from(Redacted.value(secret))),
      },
      { concurrency: 2 },
    ).pipe(
      Effect.mapError(
        () =>
          new ProvisioningError({
            step: "hmac",
            message: "Could not encrypt the archive HMAC pair with Merlin.",
          }),
      ),
    );
  }),
);
