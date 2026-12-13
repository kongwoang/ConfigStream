"use client";

import { useEffect, useState } from "react";
import { z } from "zod";
import { PipelineFlow } from "./pipeline-flow";
import saved from "@/public/research/lakehouse.json";

const stage = z.object({
  stage: z.enum(["kafka", "after_commit", "stream", "verified"]),
  seconds: z.number().nonnegative(),
  acknowledged: z.number().int().positive().optional(),
  driver: z.string().optional(),
  topic: z.string().optional(),
  exact_projection: z.string().optional(),
  query_id: z.string().uuid().optional(),
  manifest_sha256: z
    .string()
    .regex(/^[0-9a-f]{64}$/)
    .optional(),
  checkpoint_ack: z.boolean().optional(),
  raw_rows: z.number().int().optional(),
  offsets: z.number().int().optional(),
  snapshots: z.number().int().optional(),
  adjacent_diffs: z.number().int().optional(),
  commit: z
    .object({
      manifest_sha256: z.string(),
      checkpoint_ack: z.boolean(),
      query_id: z.string().uuid(),
    })
    .optional(),
});
const schema = z.object({
  run_id: z.string().regex(/^[a-f0-9]{10}$/),
  updated_at: z.iso.datetime({ offset: true }),
  airflow: z.boolean().optional(),
  failed_at: z
    .enum([
      "preparing",
      "seed",
      "fail-stream",
      "stream",
      "batch",
      "restoring",
      "iceberg",
      "dbt",
      "index",
      "dashboard",
    ])
    .optional(),
  status: z.enum([
    "preparing",
    "seed",
    "fail-stream",
    "stream",
    "batch",
    "restoring",
    "iceberg",
    "dbt",
    "index",
    "dashboard",
    "verified",
    "failed",
  ]),
  stages: z.array(stage).max(4),
  iceberg: z
    .object({
      history: z.object({
        files: z.tuple([z.number(), z.number()]),
        added_column: z.string(),
      }),
    })
    .optional(),
  quality: z
    .object({
      tests_passed: z.number().int().positive(),
      asset_id: z.string(),
      query_id: z.string(),
    })
    .optional(),
  published_asset: z.string().optional(),
});

export type Run = z.infer<typeof schema>;
const sample = schema.parse(saved);
const progress = {
  preparing: "Preparing the K3s run",
  seed: "Sending Kafka messages",
  "fail-stream": "Writing the batch before interruption",
  stream: "Restarting from the checkpoint",
  batch: "Counting offsets and checking changes",
  restoring: "Restoring search",
  iceberg: "Building Iceberg tables",
  dbt: "Checking data quality in Trino",
  index: "Publishing metadata",
  dashboard: "Checking live history",
};
export function RecoveryRun({ compact }: { compact: boolean }) {
  const [latest, setRun] = useState<Run | null>(null);
  useEffect(() => {
    if (
      location.port !== "13000" ||
      !["127.0.0.1", "localhost"].includes(location.hostname)
    )
      return;
    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    async function refresh() {
      try {
        const response = await fetch("/demo-run.json", {
          cache: "no-store",
          signal: AbortSignal.timeout(4000),
        });
        const data = schema.parse(await response.json());
        if (active) setRun(data);
      } catch {
        if (active) setRun(null);
      }
      if (active) timer = setTimeout(refresh, 1800);
    }
    void refresh();
    return () => {
      active = false;
      clearTimeout(timer);
    };
  }, []);
  const run = latest ?? sample;
  const [seed, fault, restart, batch] = run.stages;
  const valid =
    seed?.stage === "kafka" &&
    fault?.stage === "after_commit" &&
    restart?.stage === "stream" &&
    batch?.stage === "verified" &&
    batch.exact_projection === "PASS" &&
    !!seed.acknowledged &&
    !!fault.query_id &&
    !!fault.manifest_sha256 &&
    fault.checkpoint_ack === false &&
    !!batch.commit?.checkpoint_ack &&
    batch.commit.query_id === batch.query_id &&
    fault.query_id === restart.query_id &&
    restart.query_id === batch.query_id &&
    fault.manifest_sha256 === batch.commit.manifest_sha256 &&
    batch.raw_rows === seed.acknowledged &&
    batch.offsets === batch.raw_rows &&
    batch.snapshots === 2 &&
    batch.adjacent_diffs === 1;
  const published =
    valid &&
    run.status === "verified" &&
    run.published_asset === `demo-${run.run_id}-router` &&
    !!run.iceberg &&
    run.iceberg.history.files[0] === 2 &&
    run.iceberg.history.files[1] === 1 &&
    run.quality?.asset_id === run.published_asset &&
    run.quality.tests_passed >= 9;
  const state =
    run.status === "verified"
      ? published
        ? "Pipeline verified"
        : valid && !run.iceberg
          ? "Recovery verified"
          : "Inconsistent result"
      : run.status === "failed"
        ? "Run stopped"
        : progress[run.status];
  const max = Math.max(1, ...run.stages.map((s) => s.seconds));
  return (
    <>
      <PipelineFlow
        key={run.run_id}
        compact={compact}
        run={run}
        state={state}
        published={published}
        recorded={!latest}
      />
      {!compact && run.stages.length > 0 && (
        <section className="rounded-xl border p-5 text-sm">
          <h2 className="font-semibold">K3s stage duration</h2>
          <p className="mb-4 mt-1 text-xs text-muted-foreground">
            Elapsed time per job, including pod startup and scheduling
          </p>
          {run.stages.map((stage, i) => (
            <div
              key={stage.stage}
              className="my-2 grid grid-cols-[108px_1fr_68px] items-center gap-2 text-xs"
            >
              <span>
                {
                  [
                    "Kafka producer",
                    "Driver fault",
                    "Stream restart",
                    "Batch readback",
                  ][i]
                }
              </span>
              <div className="h-2 overflow-hidden rounded-full bg-muted">
                <div
                  className={
                    i === 1
                      ? "h-full rounded-full bg-amber-500"
                      : "h-full rounded-full bg-teal-600"
                  }
                  style={{ width: (100 * stage.seconds) / max + "%" }}
                />
              </div>
              <span className="text-right tabular-nums">
                {stage.seconds.toFixed(2)} s
              </span>
            </div>
          ))}
          <div className="mt-4 space-y-2 border-t pt-3">
            {valid && (
              <p>
                Manifest SHA-256 matched before and after restart.{" "}
                {batch.offsets?.toLocaleString("en-US")} distinct Kafka offsets
                checked.
              </p>
            )}
            {fault && (
              <details>
                <summary className="cursor-pointer">
                  Compare commit evidence
                </summary>
                <div className="mt-2 font-mono text-xs break-all">
                  <p>Query {fault.query_id}</p>
                  <p>Before · {fault.manifest_sha256}</p>
                  <p>After · {batch?.commit?.manifest_sha256 ?? "Pending"}</p>
                </div>
              </details>
            )}
          </div>
        </section>
      )}
    </>
  );
}
