import {
  Database,
  FileArchive,
  Globe,
  Layers,
  Network,
  ShieldCheck,
  Table2,
  Zap,
} from "lucide-react";
import { count } from "@/lib/formatting";
import type { Catalog } from "@/lib/schemas/catalog";
import { AirflowLink, useMart, type Mart } from "./rpki-mart";
import { useLiveRun, RunControls, type Progress } from "./live-run";
import { PipelineFlow, type Station } from "./pipeline-flow";

const spark = "src/spark/rpki_job.py";
const ingest = "kafka_spark_k3s";
const publish = "iceberg_trino_dbt";

function metric(value: number | null | undefined, unit: string) {
  return value == null ? undefined : count(value) + " " + unit;
}

function stations(data: Mart | null, pending?: Progress): Station[] {
  const chunks = data ? count(data.messages - data.retries) : "Source";
  const messages = data?.messages ?? pending?.messages;
  const offsets = messages ? count(messages) : "Kafka";
  const rows = metric(data?.silver ?? pending?.silver, "rows");
  const permissions = data?.gold ?? pending?.gold;
  const last = data?.daily.at(-1);
  return [
    {
      name: "RIPE NCC",
      icon: FileArchive,
      task: ingest,
      runtime: "Host → MinIO on K3s",
      metric: metric(data ? 14 : pending?.archives, "archives"),
      record: ["Daily XZ files", "Check SHA-256", "MinIO source/"],
      text: "The runner checks the RIPE NCC archive for each day from 1 to 14 September 2026 and uploads the original files to the run’s MinIO prefix.",
      source: "infra/k8s/scripts/rpki_demo.py#L116",
      entry: "stage()",
      proof: data?.run_id && `closure-demo-${data.run_id}/source/`,
    },
    {
      name: "Kafka",
      icon: Network,
      task: ingest,
      runtime: "Producer + Kafka · K3s",
      metric: metric(messages, "deliveries"),
      record: [
        chunks + " chunks",
        data ? "Retry " + data.retries + " chunks" : "Retry by key",
        offsets + " offsets",
      ],
      text: "The producer groups up to 1,000 rows by day and chunk number. It sends the first chunk of every day twice. Kafka gives each delivery its own offset.",
      source: `${spark}#L19`,
      entry: "seed()",
    },
    {
      name: "Bronze",
      icon: Database,
      task: ingest,
      runtime: "Spark stream → MinIO · K3s",
      metric: metric(data?.messages ?? pending?.read, "offsets"),
      record: [
        "Kafka log",
        data ? data.batches.length + " micro-batches" : "Micro-batches",
        "Bronze Parquet",
      ],
      text: "Spark Structured Streaming retains every key, payload, topic, partition and offset. It checks the complete offset range before building Silver.",
      source: `${spark}#L57`,
      entry: "write_bronze()",
      proof: data
        ? "Pending after each batch: " +
          data.batches.map((b) => count(b.pending)).join(" → ")
        : messages
          ? count(pending?.read ?? 0) + " / " + offsets + " offsets"
          : undefined,
    },
    {
      name: "Silver",
      icon: Zap,
      task: ingest,
      runtime: "Spark batch → MinIO · K3s",
      metric: rows,
      record: [
        offsets + " deliveries",
        "Deduplicate + expand",
        rows ?? "Daily rows",
      ],
      text: "Spark rejects conflicting hashes for the same day and chunk. A broadcast join keeps the earliest offset for each key. Spark expands each payload into typed daily observations.",
      source: `${spark}#L94`,
      entry: "canonical()",
      proof: chunks + " unique chunks · day_id · asn · prefix · max_length",
    },
    {
      name: "Gold",
      icon: Layers,
      task: ingest,
      runtime: "Spark batch → MinIO · K3s",
      metric: metric(permissions, "permissions"),
      record: [
        rows ?? "Daily rows",
        "Bitwise OR",
        metric(permissions, "masks") ?? "Permission masks",
      ],
      text: "Spark groups by ASN, prefix and maximum prefix length. Each day contributes one bit. A permission seen on days 1 and 3 but absent on day 2 has the three-day mask 101.",
      proof: "bit_or(shiftleft(1, day_id - 1))",
      source: `${spark}#L113`,
      entry: "membership()",
    },
    {
      name: "Iceberg",
      icon: Table2,
      task: publish,
      runtime: "PyIceberg · host / MinIO · K3s",
      metric: metric(data ? 3 : pending?.tables, "tables"),
      record: ["XCom run ID", "Register Parquet", "3 Iceberg tables"],
      text: "Airflow passes only the run ID. PyIceberg registers Bronze, Silver and Gold in place. Trino reads the files from MinIO and compares each table count with Spark.",
      source: "infra/lakehouse/rpki.py#L77",
      entry: "iceberg()",
      proof: data?.run_id && "XCom · " + data.run_id,
    },
    {
      name: "Trino + dbt",
      icon: ShieldCheck,
      task: publish,
      runtime: "Trino · K3s / dbt · host",
      metric: metric(data?.tests ?? pending?.tests, "tests passed"),
      record: ["Gold masks", "Calendar + lag", "14 daily balances"],
      text: "dbt sends SQL to Trino. The model counts equal masks, expands them across 14 days and compares consecutive days. Day one is the baseline. The runner checks all totals against SQLite.",
      source: "infra/lakehouse/dbt/models/rpki_daily.sql#L1",
      entry: "rpki_daily.sql",
      proof: data ? "Trino · " + data.query_id : undefined,
    },
    {
      name: "Dashboard",
      icon: Globe,
      task: publish,
      runtime: "Verified export → Next.js · host",
      metric: data ? data.daily.length + " days verified" : undefined,
      record: last
        ? [
            `Sep ${last.day} · ${count(last.active)} active`,
            `+${last.added} added · −${last.removed} removed`,
            `Net ${last.added! - last.removed!}`,
          ]
        : ["Verified mart", "Publish JSON", "RPKI States"],
      text: "Once validation and a rollback test on a scratch table pass, the dashboard reads the verified daily export. It compares every balance with the independent reference before drawing the chart.",
      source: "frontend/components/dashboard/rpki-mart.tsx#L73",
      entry: "useMart()",
      proof: data ? "Trino · " + data.query_id : undefined,
    },
  ];
}

export function RpkiFlow({
  days,
  compact = false,
  report = false,
}: {
  days: Catalog["rpki_days"];
  compact?: boolean;
  report?: boolean;
}) {
  const live = useLiveRun("rpki", report);
  const { data, latest } = useMart(days, report, live.run?.state);
  const run = live.run;
  const pending = live.submitting ? undefined : live.state?.progress;
  const missing =
    run?.state === "success" &&
    (run.id.startsWith("dashboard-") || !!pending) &&
    (!latest ||
      data?.airflow_run !== run.id ||
      (!!pending && data?.run_id !== pending.run_id));
  const tracking = live.busy || live.failed || missing;
  const controls = !compact && <RunControls live={live} />;
  if (!data && !tracking)
    return (
      <>
        {controls}
        <p role="alert" className="text-destructive">
          Trino result rejected. Check the daily balances and batch counts.
        </p>
      </>
    );
  const phase = pending?.stage ?? "source";
  const step = {
    source: 0,
    kafka: 1,
    bronze: 2,
    silver: 3,
    gold: 4,
    restoring: 4,
    iceberg: 5,
    trino: 6,
    publish: 7,
  }[phase];
  const nodes = stations(tracking ? null : data, pending);
  const title = live.failed
    ? "Run stopped"
    : missing
      ? "Waiting for verified export"
      : live.busy
        ? live.queued
          ? "Awaiting scheduler"
          : nodes[step].name
        : latest
          ? "Latest verified mart"
          : "Report run";
  return (
    <>
      {controls}
      {missing && !live.busy && (
        <p role="alert" className="text-warning">
          The verified result for this run is unavailable. Checking again…
        </p>
      )}
      <PipelineFlow
        key={tracking ? (run?.id ?? "starting") : data?.query_id}
        title="RPKI pipeline"
        meta={`Airflow · rpki_history · ${title}`}
        preview={
          compact
            ? {
                href: report ? "/operations/?run=report" : "/operations/",
                label: "Explore RPKI pipeline",
              }
            : undefined
        }
        xcom={
          tracking ? (step >= 5 ? pending?.run_id : undefined) : data?.run_id
        }
        timestamp={
          tracking
            ? run?.start_date
              ? run.start_date.replace(" ", "T") + "Z"
              : undefined
            : data?.verified_at
        }
        nodes={nodes}
        step={step}
        complete={!tracking}
        queued={live.queued}
        offline={live.offline}
        stopped={live.failed}
        action={
          tracking
            ? undefined
            : {
                href: latest ? "/rpki/" : "/rpki/?run=report",
                label: "Open RPKI States",
              }
        }
      >
        {tracking && step < 5 && pending?.run_id && (
          <span className="text-muted-foreground">Run · {pending.run_id}</span>
        )}
        {latest && !live.state && data && (
          <AirflowLink run={data.airflow_run} />
        )}
      </PipelineFlow>
    </>
  );
}
