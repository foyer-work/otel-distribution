import * as GCP from "@alchemy.run/gcp";
import * as Output from "alchemy/Output";

import { type Base, VmGroup } from "./base";
import { project } from "./cloud";

export const ClickHouse = (base: Base) =>
  VmGroup(
    base,
    base.server,
    [
      { name: "ch-node-a", zone: "us-west1-a" },
      { name: "ch-node-b", zone: "us-west1-b" },
    ],
    "n2-highmem-4",
    1024,
  );

// Apply after the manually installed Ops Agents are reporting.
export const DiskAlert = (vmIds: Output.Output<string[]>, notificationChannel: string) =>
  GCP.Monitoring.AlertPolicy("VmDiskUsage", {
    displayName: "Foyer OTel VM disk usage > 85%",
    conditions: [
      {
        displayName: "Any OTel VM filesystem above 85% for 10 minutes",
        conditionThreshold: {
          filter: vmIds.pipe(
            Output.map((ids) =>
              [
                'resource.type = "gce_instance"',
                `resource.labels.project_id = "${project}"`,
                'metric.type = "agent.googleapis.com/disk/percent_used"',
                'metric.labels.state = "used"',
                `(${ids.map((id) => `resource.labels.instance_id = "${id}"`).join(" OR ")})`,
              ].join(" AND "),
            ),
          ),
          comparison: "COMPARISON_GT",
          thresholdValue: 85,
          duration: "600s",
          aggregations: [{ alignmentPeriod: "60s", perSeriesAligner: "ALIGN_MEAN" }],
          trigger: { count: 1 },
        },
      },
    ],
    notificationChannels: [notificationChannel],
  });
