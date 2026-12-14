"use client";

import { useEffect, useState } from "react";
import { z } from "zod";
import {
  Database,
  Globe,
  Layers,
  Network,
  RotateCcw,
  Search,
  ShieldCheck,
  Zap,
} from "lucide-react";
import { RunControls, useLiveRun } from "./live-run";
import { PipelineFlow, type Station } from "./pipeline-flow";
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
  airflow_run: z.string().optional(),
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
const position = {
  preparing: 0,
  seed: 0,
  "fail-stream": 1,
  stream: 3,
  batch: 3,
  restoring: 3,
  iceberg: 4,
  dbt: 5,
  index: 6,
  dashboard: 7,
  verified: 8,
  failed: 0,
};

function stations(run: Run): Station[] {
  const [seed, fault, restart, batch] = run.stages;
  const count = seed?.acknowledged?.toLocaleString("en-US");
  const tests = run.quality?.tests_passed;
  const recovery =
    run.airflow || run.iceberg ? "kafka_spark_recovery" : "router_demo";
  return [
    {
      record: [
        "v1, v2, v1 again",
        "Publish by device",
        count ? count + " offsets" : "Kafka offsets",
      ],
      name: "Kafka",
      task: recovery,
      runtime: "Producer + Kafka · K3s",
      source: "infra/k8s/application.py#L110",
      entry: "seed()",
      icon: Network,
      metric: count && count + " deliveries",
      text: "Each group sends timeout=10, then timeout=20, then the original v1 again. Every delivery has a distinct Kafka offset, including repeats.",
      proof: seed?.topic,
    },
    {
      record: [
        count ? count + " deliveries" : "Kafka deliveries",
        "Deduplicate + pair",
        "2 versions · 1 pair",
      ],
      name: "Spark Streaming",
      task: recovery,
      runtime: "Structured Streaming · K3s",
      source: "src/spark/streaming/stateful.py#L265",
      entry: "stateful_records()",
      icon: Zap,
      metric: fault && "Stop after commit",
      text: "Spark deduplicates by snapshot ID and pairs versions by device. The driver stops after MinIO commits the files, before Spark acknowledges the checkpoint.",
      proof: fault?.driver,
    },
    {
      record: ["Parquet files", "Publish manifest", "ACK pending"],
      name: "MinIO",
      task: recovery,
      runtime: "Parquet + manifest · K3s",
      source: "src/spark/streaming/sinks/lake.py#L155",
      entry: "write_lake_batch()",
      icon: Database,
      metric: fault && "Batch committed",
      text: "Parquet retains every raw delivery. A manifest lists the committed files and their checksums. The driver stopped before Spark acknowledged this batch.",
      proof: fault?.manifest_sha256,
    },
    {
      record: ["Read checkpoint", "Verify SHA-256", "ACK recorded"],
      name: "Spark recovery",
      task: recovery,
      runtime: "Spark stream + batch · K3s",
      source: "infra/k8s/application.py#L178",
      entry: "batch()",
      icon: RotateCcw,
      metric: batch
        ? batch.snapshots + " versions · " + batch.adjacent_diffs + " diff"
        : restart && "Stream resumed",
      text: "Spark resumes from the checkpoint. A separate batch job reads the lake and checks each Kafka offset, both versions and the line that changed from timeout=10 to timeout=20.",
      proof: batch?.query_id,
    },
    {
      record: ["2 snapshot files", "Compact", "1 file · 2 rows"],
      name: "Iceberg + DuckDB",
      task: "iceberg_and_duckdb",
      runtime: "PyIceberg + DuckDB · host",
      source: "infra/lakehouse/tables.py#L113",
      entry: "build()",
      icon: Layers,
      metric:
        run.iceberg && run.iceberg.history.files.join(" → ") + " data files",
      text: "DuckDB verifies offsets. PyIceberg writes metadata tables on MinIO, adds a column and combines two files. Reading the first table snapshot still returns only v1.",
      proof: run.iceberg?.history.added_column,
    },
    {
      record: ["2 versions · 1 change", "Validate IDs", "1 device summary"],
      name: "Trino + dbt",
      task: "trino_dbt_build",
      runtime: "Trino + dbt · host",
      source: "infra/lakehouse/dbt/models/asset_summary.sql#L1",
      entry: "asset_summary.sql",
      icon: ShieldCheck,
      metric: tests ? tests + " tests passed" : undefined,
      text: "Trino reads Iceberg from MinIO. dbt builds the device summary and checks required fields, unique IDs and adjacent versions. A failed check blocks publication.",
      proof: run.quality?.query_id,
    },
    {
      record: ["Verified IDs", "Upsert metadata", "Search index"],
      name: "Elasticsearch",
      task: "publish_elasticsearch",
      runtime: "Elasticsearch · K3s",
      source: "infra/lakehouse/pipeline.py#L35",
      entry: "index()",
      icon: Search,
      metric:
        (run.status === "dashboard" || run.published_asset) &&
        "Metadata indexed",
      text: "The index receives only approved metadata. Stable snapshot and diff IDs let the publisher retry without adding duplicate search results.",
      proof: run.quality?.asset_id,
    },
    {
      record:
        run.published_asset && batch?.exact_projection === "PASS"
          ? ["v1 · timeout=10", "v2 · timeout=20", "1 changed line"]
          : ["Indexed metadata", "Read via API", "1 changed line"],
      name: "FastAPI + UI",
      task: "verify_dashboard",
      runtime: "FastAPI on K3s → host",
      source: "infra/lakehouse/pipeline.py#L46",
      entry: "dashboard()",
      icon: Globe,
      metric: run.published_asset && "History verified",
      text: "The dashboard requests this run’s device from FastAPI. The verifier compares the returned snapshot and change IDs with Trino’s results.",
      proof: run.published_asset,
    },
  ];
}

export function RecoveryRun({
  compact = false,
  report = false,
}: {
  compact?: boolean;
  report?: boolean;
}) {
  const live = useLiveRun("router", report);
  const [latest, setRun] = useState<Run | null>(null);
  useEffect(() => {
    if (
      report ||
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
  }, [report]);
  const newerStandalone =
    latest &&
    !latest.airflow_run &&
    live.run?.end_date &&
    Date.parse(latest.updated_at) >
      Date.parse(live.run.end_date.replace(" ", "T") + "Z");
  const tracking =
    live.busy ||
    (!newerStandalone &&
      (live.failed || live.run?.id.startsWith("dashboard-")));
  const waiting =
    live.submitting || (tracking && latest?.airflow_run !== live.run?.id);
  const run: Run = waiting
    ? {
        run_id: "",
        status: "preparing",
        airflow: true,
        stages: [],
        updated_at: "",
      }
    : (latest ?? sample);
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
  const failed = live.failed && !newerStandalone;
  const state = failed
    ? "Run stopped"
    : waiting && !live.busy
      ? "Result unavailable"
      : run.status === "verified"
        ? published
          ? "Pipeline verified"
          : valid && !run.iceberg
            ? "Recovery verified"
            : "Inconsistent result"
        : run.status === "failed"
          ? "Run stopped"
          : progress[run.status];
  const full = !!(run.airflow || run.iceberg || run.failed_at === "iceberg");
  const nodes = stations(run).slice(0, full ? 8 : 4);
  const complete =
    !failed && !live.busy && (state === "Recovery verified" || published);
  const stopped =
    failed ||
    run.status === "failed" ||
    (run.status === "verified" && !complete && !live.busy);
  const step = stopped
    ? position[
        run.failed_at ?? (run.status === "verified" ? "batch" : "failed")
      ]
    : position[run.status];
  const source = waiting
    ? "Waiting for run data"
    : !latest
      ? "Report run"
      : complete || stopped
        ? "Last run"
        : "Stage updates";
  const max = Math.max(1, ...run.stages.map((s) => s.seconds));
  return (
    <>
      {!compact && <RunControls live={live} />}
      <PipelineFlow
        key={run.run_id}
        preview={
          compact
            ? {
                href:
                  "/operations/?flow=router" + (report ? "&run=report" : ""),
                label: "Explore router recovery",
              }
            : undefined
        }
        title={"Router recovery · " + state}
        meta={`${full ? "Airflow · configstream" : "Spark on K3s"} · ${source}${full && run.iceberg ? "" : " " + run.run_id}`}
        xcom={full && run.iceberg ? run.run_id : undefined}
        timestamp={run.updated_at}
        nodes={nodes}
        complete={complete}
        queued={live.queued || waiting}
        offline={live.offline}
        stopped={stopped}
        step={step}
        fault={fault ? 1 : undefined}
        action={
          complete && published && latest
            ? {
                href: `/history/?asset=${run.published_asset}`,
                label: "Open live history",
              }
            : undefined
        }
      />
      {!compact && run.stages.length > 0 && (
        <details className="rounded-lg border bg-card px-4 text-sm">
          <summary className="cursor-pointer py-3 font-medium hover:text-primary">
            Recovery timing and checks
          </summary>
          <section className="border-t py-4">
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
                        ? "h-full rounded-full bg-chart-2"
                        : "h-full rounded-full bg-chart-1"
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
                  {batch.offsets?.toLocaleString("en-US")} distinct Kafka
                  offsets checked.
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
        </details>
      )}
    </>
  );
}
