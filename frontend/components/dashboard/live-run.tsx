"use client";

import { useEffect, useState } from "react";
import { Play, Radio } from "lucide-react";
import { Button } from "@/components/ui/button";

type Flow = "rpki" | "router";
export type Progress = {
  run_id: string;
  stage:
    | "source"
    | "kafka"
    | "bronze"
    | "silver"
    | "gold"
    | "restoring"
    | "iceberg"
    | "trino"
    | "publish";
  archives?: number;
  messages?: number;
  read?: number;
  silver?: number | null;
  gold?: number;
  tables?: number;
  tests?: number;
  interrupted?: boolean;
  replacement?: string;
};
type State = {
  dag: string;
  blocked: string | null;
  run: {
    id: string;
    state: "queued" | "running" | "failed" | "success";
    start_date: string | null;
    end_date: string | null;
  } | null;
  task: { task_id: string; state: string } | null;
  progress?: Progress;
};

export function useLiveRun(flow: Flow, report: boolean) {
  const [state, setState] = useState<State | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [offline, setOffline] = useState(false);
  const [error, setError] = useState("");
  const path = "/control/" + flow;
  useEffect(() => {
    if (
      report ||
      submitting ||
      location.port !== "13000" ||
      !["localhost", "127.0.0.1"].includes(location.hostname)
    )
      return;
    let closed = false;
    let timer: ReturnType<typeof setTimeout>;
    async function read() {
      try {
        const response = await fetch(path, {
          cache: "no-store",
          signal: AbortSignal.timeout(4500),
        });
        if (!response.ok) throw new Error();
        const next = await response.json();
        if (closed) return;
        setState(next);
        setOffline(false);
        if (!next) return;
      } catch {
        if (!closed) setOffline(true);
      }
      if (!closed) timer = setTimeout(read, 1200);
    }
    void read();
    return () => {
      closed = true;
      clearTimeout(timer);
    };
  }, [report, path, submitting]);

  async function start(config: object) {
    setSubmitting(true);
    setError("");
    try {
      const response = await fetch(path, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-ConfigStream": "run",
        },
        body: JSON.stringify(config),
        signal: AbortSignal.timeout(35000),
      });
      const next = await response.json();
      if (response.ok) setState(next);
      else setError(next.error || "Check Airflow before retrying.");
    } catch {
      setError("No response. Check Airflow before retrying.");
    } finally {
      setSubmitting(false);
    }
  }
  const run = submitting ? undefined : state?.run;
  const queued = submitting || run?.state === "queued";
  const busy = queued || run?.state === "running";
  const failed = run?.state === "failed";
  return {
    flow,
    state,
    run,
    busy,
    queued,
    failed,
    offline,
    error,
    submitting,
    start,
  };
}

export function RunControls({ live }: { live: ReturnType<typeof useLiveRun> }) {
  const { flow, state, run, submitting, busy, failed, offline, error, start } =
    live;
  const rpki = flow === "rpki";
  const [size, setSize] = useState(rpki ? 1000 : 100);
  const [drill, setDrill] = useState(false);
  if (!state && !offline) return null;
  const pending = submitting ? undefined : state?.progress;
  const status = submitting
    ? "Submitting to Airflow"
    : run?.state === "queued"
      ? "Queued"
      : state?.task?.state === "up_for_retry"
        ? "Retry pending"
        : failed
          ? "Failed"
          : busy
            ? "Running"
            : run?.id.startsWith("dashboard-")
              ? "DAG succeeded"
              : "";
  const graph = new URLSearchParams({ tab: "graph" });
  if (run) graph.set("dag_run_id", run.id);
  const startTime =
    run?.start_date && Date.parse(run.start_date.replace(" ", "T") + "Z");
  const end = run?.end_date
    ? Date.parse(run.end_date.replace(" ", "T") + "Z")
    : Date.now();
  const elapsed = startTime
    ? Math.max(0, Math.floor((end - startTime) / 1000))
    : 0;
  const blocked = offline ? "Airflow connection lost" : state?.blocked;
  return (
    <div className="flex flex-wrap items-center gap-x-4 gap-y-2 text-sm">
      {state && (
        <a
          href={"http://127.0.0.1:18080/dags/" + state.dag + "/grid?" + graph}
          target="_blank"
          rel="noreferrer"
          className="font-medium text-primary hover:underline"
        >
          Airflow ↗
        </a>
      )}
      {status && (
        <span
          aria-live="polite"
          className={failed ? "text-destructive" : "text-primary"}
        >
          {offline ? "Last seen · " : ""}
          {status}
          {!submitting && !offline && elapsed > 0 && " · " + elapsed + "s"}
        </span>
      )}
      {busy && !submitting && (
        <>
          <span className="flex items-center gap-2 text-processing">
            <Radio size={16} />
            {state?.task?.task_id || "Waiting for scheduler"}
          </span>
          {pending?.messages && (
            <span className="flex items-center gap-2 tabular-nums">
              {pending.stage === "bronze" && (
                <progress
                  className="h-2 w-24 accent-primary"
                  aria-label="Kafka offsets written to Bronze"
                  value={pending.read ?? 0}
                  max={pending.messages}
                />
              )}
              Kafka backlog ·{" "}
              {(pending.messages - (pending.read ?? 0)).toLocaleString("en-US")}
            </span>
          )}
          {pending?.stage === "restoring" && <span>Restoring search</span>}
        </>
      )}
      {pending?.replacement ? (
        <span className="text-primary">Executor replaced</span>
      ) : (
        busy &&
        pending?.interrupted && (
          <span className="text-warning">Executor interrupted</span>
        )
      )}
      {((blocked && !busy) || offline) && (
        <span className="text-warning">{blocked}</span>
      )}
      {error && (
        <span role="alert" className="text-destructive">
          {error}
        </span>
      )}
      {!busy && state && (
        <div className="ml-auto flex flex-wrap items-center gap-3">
          <select
            aria-label={rpki ? "Offsets per batch" : "Router deliveries"}
            className="rounded-md border bg-card p-1.5 text-sm"
            value={size}
            onChange={(e) => setSize(Number(e.target.value))}
          >
            {(rpki ? [500, 1000, 2000] : [100, 500, 1000]).map((n) => (
              <option key={n} value={n}>
                {rpki
                  ? n + " offsets / batch"
                  : (3 * n).toLocaleString("en-US") + " deliveries"}
              </option>
            ))}
          </select>
          {rpki ? (
            <label className="flex items-center gap-1.5">
              <input
                type="checkbox"
                className="accent-primary"
                checked={drill}
                onChange={(e) => setDrill(e.target.checked)}
              />
              Replace executor
            </label>
          ) : (
            <span className="text-warning">Driver restart</span>
          )}
          <Button
            disabled={!!blocked}
            onClick={() =>
              start(
                rpki ? { limit: size, lose_executor: drill } : { copies: size },
              )
            }
          >
            <Play />
            Run pipeline
          </Button>
        </div>
      )}
    </div>
  );
}
