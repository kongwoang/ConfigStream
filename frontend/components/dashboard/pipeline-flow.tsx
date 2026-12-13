"use client";

import { useEffect, useState } from "react";
import {
  ArrowUpRight,
  ArrowRight,
  Check,
  CircleAlert,
  Database,
  FileStack,
  Globe,
  Layers,
  Network,
  Pause,
  Play,
  RotateCcw,
  Search,
  ShieldCheck,
  Zap,
} from "lucide-react";
import type { Run } from "./recovery-run";
import styles from "./pipeline-flow.module.css";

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

function stations(run: Run) {
  const [seed, fault, restart, batch] = run.stages;
  const count = seed?.acknowledged?.toLocaleString("en-US");
  const tests = run.quality?.tests_passed;
  return [
    {
      record: ["v1 · 10", "v2 · 20", "v1 · 10 again"],
      name: "Kafka",
      source: "src/messaging/kafka_producer.py",
      icon: Network,
      metric: count && count + " deliveries",
      text: "Each group sends v1, v2 and v1 again. Every delivery has a distinct Kafka offset, including repeats.",
      proof: seed?.topic,
    },
    {
      record: [
        count ? count + " deliveries" : "Kafka deliveries",
        "2 unique IDs",
        "1 adjacent pair",
      ],
      name: "Spark Streaming",
      source: "src/spark/streaming/stateful.py",
      icon: Zap,
      metric: fault && "Driver stopped",
      text: "Spark deduplicates by snapshot ID and pairs versions by device. The driver stops after MinIO commits the files, before Spark acknowledges the checkpoint.",
      proof: fault?.driver,
    },
    {
      record: ["Raw + processed", "Manifest saved", "ACK pending"],
      name: "MinIO",
      source: "src/spark/streaming/sinks/lake.py",
      icon: Database,
      metric: fault && "Batch committed",
      text: "Parquet retains every raw delivery. A manifest lists the committed files and their checksums. The driver stopped before Spark acknowledged this batch.",
      proof: fault?.manifest_sha256,
    },
    {
      record: ["Read checkpoint", "Verify SHA-256", "ACK recorded"],
      name: "Spark recovery",
      source: "infra/k8s/application.py",
      icon: RotateCcw,
      metric: batch
        ? batch.snapshots + " versions · " + batch.adjacent_diffs + " diff"
        : restart && "Stream resumed",
      text: "Spark resumes from the checkpoint. A separate batch job reads the lake and checks each Kafka offset, both versions and the line that changed from timeout=10 to timeout=20.",
      proof: batch?.query_id,
    },
    {
      record: ["Snapshot v1", "Append v2", "Compact files"],
      name: "Iceberg",
      source: "infra/lakehouse/tables.py",
      icon: Layers,
      metric:
        run.iceberg && run.iceberg.history.files.join(" → ") + " data files",
      text: "DuckDB verifies offsets. PyIceberg writes metadata tables on MinIO, adds a column and combines two files. Reading the first table snapshot still returns only v1.",
      proof: run.iceberg?.history.added_column,
    },
    {
      record: ["2 versions", "1 change", "1 device summary"],
      name: "Trino + dbt",
      source: "infra/lakehouse/dbt/models/asset_summary.sql",
      icon: ShieldCheck,
      metric: tests && tests + " tests passed",
      text: "Trino queries Iceberg on MinIO. dbt checks unique IDs, missing fields and adjacent versions before producing a summary per device. A failed check blocks publication.",
      proof: run.quality?.query_id,
    },
    {
      record: ["Snapshot IDs", "Diff ID", "Search index"],
      name: "Elasticsearch",
      source: "infra/lakehouse/pipeline.py",
      icon: Search,
      metric:
        (run.status === "dashboard" || run.published_asset) &&
        "Metadata indexed",
      text: "The index receives only approved metadata. Stable snapshot and diff IDs let the publisher retry without adding duplicate search results.",
      proof: run.quality?.asset_id,
    },
    {
      record: ["v1 · timeout=10", "v2 · timeout=20", "1 changed line"],
      name: "FastAPI + UI",
      source: "src/api/service.py",
      icon: Globe,
      metric: run.published_asset && "History verified",
      text: "The dashboard requests this run’s device from FastAPI. The verifier compares the returned snapshot and change IDs with Trino’s results.",
      proof: run.published_asset,
    },
  ];
}

export function PipelineFlow({
  run,
  state,
  published,
  recorded,
  compact,
}: {
  compact: boolean;
  run: Run;
  state: string;
  published: boolean;
  recorded: boolean;
}) {
  const [cursor, setCursor] = useState<number | null>(null);
  const [playing, setPlaying] = useState(false);
  const [picked, setPicked] = useState<number | null>(null);
  const full = !!(run.airflow || run.iceberg || run.failed_at === "iceberg");
  const nodes = stations(run).slice(0, full ? 8 : 4);
  const last = nodes.length - 1;
  const complete = state === "Recovery verified" || published;
  const stopped =
    run.status === "failed" || (run.status === "verified" && !complete);
  const step = stopped
    ? position[
        run.failed_at ?? (run.status === "verified" ? "batch" : "failed")
      ]
    : position[run.status];
  const current = cursor ?? (complete ? last + 1 : Math.min(last, step));
  const focus = Math.min(last, picked ?? current);
  const info = nodes[focus];
  const active = current <= last && !stopped && (cursor === null || playing);
  useEffect(() => {
    if (!playing || cursor === null) return;
    const timer = setTimeout(() => {
      if (cursor >= last) {
        setPlaying(false);
        setCursor(null);
      } else setCursor(cursor + 1);
    }, 2400);
    return () => clearTimeout(timer);
  }, [cursor, playing, last]);
  function play() {
    setPicked(null);
    if (cursor === null) setCursor(0);
    setPlaying(!playing);
  }
  const phases = nodes.map((_, i) => {
    if (i === current && stopped) return "failed";
    if (i === 1 && run.stages[1] && (i < current || cursor === i))
      return "fault";
    if (i < current) return "done";
    return i === current ? "active" : "waiting";
  });
  const source = recorded
    ? "Saved run"
    : complete || stopped
      ? "Last run"
      : "Stage updates";
  if (compact) {
    return (
      <a href="/operations/" className={styles.preview}>
        <div className="flex flex-wrap items-center justify-between gap-2">
          <span className="font-semibold">{state}</span>
          <span className={styles.meta}>
            {source} · {run.run_id}
          </span>
          <span className="ml-auto text-sm font-medium text-teal-200">
            Explore the pipeline →
          </span>
        </div>
        <ol>
          {nodes.map(({ name, icon: Icon }, i) => (
            <li key={name} data-phase={phases[i]} title={name}>
              <Icon size={18} />
              <span>{name}</span>
            </li>
          ))}
        </ol>
      </a>
    );
  }
  return (
    <section className={styles.flow} aria-label="Pipeline flow">
      <header>
        <div>
          <p className={styles.meta}>
            {cursor !== null ? "Walkthrough" : source}
            {" · "}
            {run.run_id} ·{" "}
            {new Date(run.updated_at)
              .toISOString()
              .slice(0, 19)
              .replace("T", " ")}{" "}
            UTC
          </p>
          <h2 aria-live="polite">
            {cursor === null
              ? "K3s replay · " + state
              : "Step " +
                (current + 1) +
                " of " +
                nodes.length +
                " · " +
                nodes[current].name}
          </h2>
        </div>
        {complete && (
          <div className="flex gap-2">
            {cursor !== null && (
              <button
                onClick={() => {
                  setCursor(null);
                  setPlaying(false);
                  setPicked(null);
                }}
              >
                Exit
              </button>
            )}
            <button onClick={play}>
              {playing ? <Pause size={15} /> : <Play size={15} />}
              {playing ? "Pause" : cursor === null ? "Replay flow" : "Resume"}
            </button>
          </div>
        )}
      </header>
      <ol className={styles.map}>
        {nodes.map(({ name, icon: Icon, metric }, i) => {
          const phase = phases[i];
          return (
            <li key={name} data-phase={phase}>
              <button
                aria-pressed={focus === i}
                onClick={() => {
                  if (cursor !== null) {
                    setCursor(i);
                    setPicked(null);
                  } else setPicked(i);
                  setPlaying(false);
                }}
              >
                <span className={styles.top}>
                  <Icon size={21} />
                  <span>0{i + 1}</span>
                  {phase === "failed" || phase === "fault" ? (
                    <CircleAlert size={15} />
                  ) : phase === "done" ? (
                    <Check size={16} />
                  ) : (
                    <i />
                  )}
                </span>
                <strong>{name}</strong>
                <span>
                  {phase === "failed"
                    ? "Stopped"
                    : phase === "waiting"
                      ? "Waiting"
                      : metric || "In progress"}
                </span>
              </button>
              {i < last && (
                <span
                  aria-hidden="true"
                  className={styles.connector}
                  data-moving={active && current === i + 1}
                >
                  <i />
                </span>
              )}
            </li>
          );
        })}
      </ol>
      <div className={styles.inspector}>
        <div className="flex flex-wrap items-center gap-2 font-semibold">
          <FileStack size={16} /> {info.name}
          {focus === 1 && run.stages[1] && (
            <span className="text-amber-300">Injected failure</span>
          )}
          <a
            href={`https://github.com/kongwoang/ConfigStream/blob/final/${info.source}`}
            target="_blank"
            rel="noopener noreferrer"
            className="ml-auto text-xs font-normal text-sky-200 underline underline-offset-4"
          >
            View code ↗
          </a>
          {picked !== null && (
            <button onClick={() => setPicked(null)}>Follow flow</button>
          )}
        </div>
        {phases[focus] === "failed" ? (
          <p role="alert">
            {info.name} stopped before verification. Check the task log for run{" "}
            {run.run_id} before retrying.
          </p>
        ) : (
          <>
            <div className="mt-2 flex flex-wrap items-center gap-2 text-xs">
              {(phases[focus] === "waiting" ||
                (phases[focus] === "active" && !complete)) && (
                <span>Expected</span>
              )}
              {info.record.map((value, i) => (
                <span className="flex items-center gap-2" key={value}>
                  {i > 0 && <ArrowRight size={13} aria-hidden="true" />}
                  <span className="rounded-md border border-slate-600 bg-slate-800 px-2 py-1 font-mono text-cyan-100">
                    {value}
                  </span>
                </span>
              ))}
            </div>
            <p>{info.text}</p>
            {focus <= current && info.proof && <code>{info.proof}</code>}
          </>
        )}
      </div>
      <div className={styles.legend}>
        <span>Completed</span>
        <span>Processing</span>
        <span>Injected fault</span>
        {stopped && <span>Stopped</span>}
        {published && !recorded && cursor === null && (
          <a href={`/history/?asset=${run.published_asset}`}>
            Open live history <ArrowUpRight size={16} />
          </a>
        )}
      </div>
    </section>
  );
}
