"use client";

import { useEffect, useState, type ReactNode } from "react";
import {
  ArrowUpRight,
  ArrowRight,
  Check,
  CircleAlert,
  FileStack,
  Pause,
  Play,
  type LucideIcon,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import styles from "./pipeline-flow.module.css";

export type Station = {
  name: string;
  task: string;
  runtime: string;
  icon: LucideIcon;
  metric: string | false | undefined;
  record: [string, string, string];
  text: string;
  source: string;
  entry: string;
  proof?: string;
};

type FlowProps = {
  title: string;
  meta: string;
  timestamp: string;
  nodes: Station[];
  action?: { href: string; label: string };
  xcom?: string;
  children?: ReactNode;
  preview?: { href: string; label: string };
  complete: boolean;
  stopped?: boolean;
  step?: number;
  fault?: number;
};

export function PipelineFlow({
  title,
  meta,
  timestamp,
  nodes,
  action,
  xcom,
  children,
  preview,
  complete,
  stopped = false,
  step = 0,
  fault,
}: FlowProps) {
  const [cursor, setCursor] = useState<number | null>(null);
  const [playing, setPlaying] = useState(false);
  const [picked, setPicked] = useState<number | null>(null);
  const last = nodes.length - 1;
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
    if (i === fault && (i < current || cursor === i)) return "fault";
    if (i < current) return "done";
    return i === current ? "active" : "waiting";
  });
  function status(index: number, metric: Station["metric"]) {
    if (phases[index] === "failed") return "Stopped";
    if (phases[index] === "waiting") return "Waiting";
    return metric || "In progress";
  }
  if (preview) {
    return (
      <a href={preview.href} className={styles.preview}>
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
          <span className="font-semibold">{title}</span>
          <span className={styles.meta}>{meta}</span>
          <span className="ml-auto text-sm font-medium text-primary">
            {preview.label} →
          </span>
        </div>
        <ol>
          {nodes.map(({ name, icon: Icon, metric }, i) => (
            <li key={name} data-phase={phases[i]}>
              <Icon size={20} />
              <strong>{name}</strong>
              <span>{status(i, metric)}</span>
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
          <h2 aria-live="polite">
            {cursor === null
              ? title
              : `Step ${current + 1} of ${nodes.length} · ${nodes[current].name}`}
          </h2>
          <p className={styles.meta}>
            {cursor !== null && "Walkthrough · "}
            {meta} ·{" "}
            {new Date(timestamp).toISOString().slice(0, 19).replace("T", " ")}{" "}
            UTC
          </p>
        </div>
        {complete && (
          <div className="flex gap-2">
            {cursor !== null && (
              <Button
                variant="outline"
                onClick={() => {
                  setCursor(null);
                  setPlaying(false);
                  setPicked(null);
                }}
              >
                Exit
              </Button>
            )}
            <Button onClick={play}>
              {playing ? <Pause size={15} /> : <Play size={15} />}
              {playing ? "Pause" : cursor === null ? "Replay flow" : "Resume"}
            </Button>
          </div>
        )}
      </header>
      {nodes.length === 8 && (
        <div className="mt-4 flex flex-wrap items-center gap-x-2 gap-y-1 border-y py-2.5 text-xs text-muted-foreground">
          {[...new Set(nodes.map((node) => node.task))].map((task, i) => (
            <span className="inline-flex items-center gap-2" key={task}>
              {i > 0 && <ArrowRight size={13} aria-hidden />}
              <code
                className={
                  task === info.task ? "font-semibold text-primary" : undefined
                }
              >
                {task}
              </code>
            </span>
          ))}
          {xcom && <span className="ml-auto font-mono">XCom · {xcom}</span>}
          {children}
        </div>
      )}
      <ol className={styles.map}>
        {nodes.map(({ name, icon: Icon, metric, runtime }, i) => {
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
                <small>{runtime}</small>
                <span>{status(i, metric)}</span>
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
          <span className="text-xs font-normal text-muted-foreground">
            {info.runtime}
          </span>
          {phases[focus] === "fault" && (
            <span className="text-warning">Injected failure</span>
          )}
          <a
            href={`https://github.com/kongwoang/ConfigStream/blob/final/${info.source}`}
            target="_blank"
            rel="noopener noreferrer"
            className="ml-auto text-xs font-normal underline underline-offset-4"
          >
            View code ↗
          </a>
          {picked !== null && (
            <button onClick={() => setPicked(null)}>Follow flow</button>
          )}
        </div>
        <div className="mt-1 break-words font-mono text-xs text-muted-foreground">
          {info.task} · {info.entry}
        </div>
        {phases[focus] === "failed" ? (
          <p role="alert" className="text-destructive">
            {info.name} stopped before verification. Check the task log before
            retrying.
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
                  <span className="sr-only">
                    {["Input", "Operation", "Output"][i]}
                  </span>
                  {i > 0 && <ArrowRight size={13} aria-hidden="true" />}
                  <span className="rounded-md border bg-card px-2 py-1 font-mono text-primary">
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
        {fault !== undefined && <span>Injected fault</span>}
        {stopped && <span data-failed>Stopped</span>}
        {action && cursor === null && (
          <Button asChild size="sm">
            <a href={action.href}>
              {action.label} <ArrowUpRight />
            </a>
          </Button>
        )}
      </div>
    </section>
  );
}
