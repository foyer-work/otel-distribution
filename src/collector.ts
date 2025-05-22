import * as GCP from "@alchemy.run/gcp";
import * as Alchemy from "alchemy";
import * as Effect from "effect/Effect";

import { collectorName, project, region } from "./cloud";

export type CollectorBase = {
  network: string;
  subnetwork: string;
  serviceAccount: string;
};

export const Collector = (base: Alchemy.InputProps<CollectorBase>) =>
  Effect.gen(function* () {
    const image = process.env.OTEL_COLLECTOR_IMAGE ?? "";
    const imagePrefix = `${region}-docker.pkg.dev/${project}/${collectorName}/${collectorName}@sha256:`;
    if (!image.startsWith(imagePrefix) || !/^[0-9a-f]{64}$/.test(image.slice(imagePrefix.length))) {
      return yield* Effect.die(
        new Error(`Set OTEL_COLLECTOR_IMAGE to ${imagePrefix}<64 hex characters>.`),
      );
    }
    const service = yield* GCP.Run.Service("Collector", {
      serviceId: collectorName,
      location: region,
      ingress: "INGRESS_TRAFFIC_ALL",
      invokerIamDisabled: true,
      scaling: { minInstanceCount: 0, maxInstanceCount: 10 },
      template: {
        serviceAccount: base.serviceAccount,
        vpcAccess: {
          networkInterfaces: [{ network: base.network, subnetwork: base.subnetwork }],
          egress: "PRIVATE_RANGES_ONLY",
        },
        containers: [
          {
            image,
            ports: [{ name: "http1", containerPort: 4318 }],
            resources: { limits: { cpu: "2", memory: "2Gi" }, cpuIdle: false },
          },
        ],
      },
    }).pipe(Alchemy.RemovalPolicy.protect());
    return service.uri;
  });
