import * as Cloudflare from "@alchemy.run/cloudflare";
import * as GCP from "@alchemy.run/gcp";
import * as Alchemy from "alchemy";
import * as Output from "alchemy/Output";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { Base } from "./src/base";
import { ClickHouse, DiskAlert } from "./src/clickhouse";
import { assertProduction, project, region } from "./src/cloud";
import { Collector, type CollectorBase } from "./src/collector";
import { Keeper } from "./src/keeper";

interface InfrastructureOutputs {
  collector: CollectorBase;
  vmIds: string[];
}

class Infrastructure extends Alchemy.Stack<Infrastructure, InfrastructureOutputs, "prod">()(
  "FoyerOtel",
) {}

// beta.88 gets the project from Credentials. Pin the target without changing token resolution.
const targetCredentials = Layer.effect(
  GCP.Credentials,
  Effect.map(GCP.Credentials, (resolve) =>
    resolve.pipe(Effect.map((credentials) => ({ ...credentials, project, region }))),
  ),
);
const providers = GCP.fromCredentials().pipe(
  Layer.provideMerge(targetCredentials),
  Layer.provideMerge(GCP.providers()),
  Layer.provideMerge(GCP.Region(region)),
);

export default Infrastructure.make(
  { providers, state: Cloudflare.state() },
  Effect.gen(function* () {
    yield* assertProduction;
    const base = yield* Base;
    const keepers = yield* Keeper(base);
    const clickhouse = yield* ClickHouse(base);
    const vms = [...keepers, ...clickhouse];
    const upstream = {
      collector: base.collector,
      vmIds: Output.all(...vms.map((vm) => vm.instanceId)),
    } satisfies Alchemy.InputProps<InfrastructureOutputs>;
    return {
      ...upstream,
      archiveBucket: base.archiveBucket,
      vms: vms.map((vm) => vm.instanceName),
      archiveHmac: { keeper: base.keeper.hmac, server: base.server.hmac },
    };
  }),
);

export const CollectorStack = Alchemy.Stack(
  "FoyerOtelCollector",
  { providers, state: Cloudflare.state() },
  Effect.gen(function* () {
    yield* assertProduction;
    const channel = process.env.OTEL_NOTIFICATION_CHANNEL ?? "";
    if (!/^projects\/foyer-work\/notificationChannels\/[0-9]+$/.test(channel)) {
      return yield* Effect.die(
        new Error(
          "Set OTEL_NOTIFICATION_CHANNEL to an existing foyer-work notification channel resource name.",
        ),
      );
    }
    const infra = yield* Infrastructure.stage.prod;
    yield* DiskAlert(infra.vmIds, channel);
    return { collectorUrl: yield* Collector(infra.collector) };
  }),
);
