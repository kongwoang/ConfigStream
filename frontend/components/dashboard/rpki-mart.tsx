"use client";

import { useEffect, useState } from "react";
import { z } from "zod";
import { ArrowRight, ExternalLink } from "lucide-react";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  CardDescription,
} from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import { count } from "@/lib/formatting";
import type { Catalog } from "@/lib/schemas/catalog";
import recorded from "@/public/research/rpki-mart.json";

const amount = z.number().int().nonnegative();
const mart = z.object({
  verified_at: z.iso.datetime({ offset: true }),
  query_id: z.string(),
  airflow_run: z.string().optional(),
  run_id: z
    .string()
    .regex(/^[a-f0-9]{10}$/)
    .optional(),
  tests: amount.min(5),
  messages: amount,
  retries: amount,
  silver: amount,
  gold: amount,
  batches: z
    .array(z.object({ messages: amount, pending: amount, ms: amount }))
    .min(1),
  daily: z
    .array(
      z.object({
        day: amount,
        active: amount,
        added: amount.nullable(),
        removed: amount.nullable(),
      }),
    )
    .length(14),
  rollback: z.tuple([z.literal(14), z.literal(15), z.literal(14)]),
});

type Days = Catalog["rpki_days"];

function matches(data: z.infer<typeof mart>, days: Days) {
  let pending = data.messages;
  return (
    data.messages === recorded.messages &&
    data.retries === recorded.retries &&
    data.gold === recorded.gold &&
    data.batches.every(
      (b) => b.messages > 0 && (pending -= b.messages) === b.pending,
    ) &&
    pending === 0 &&
    data.silver === days.reduce((n, d) => n + d.members, 0) &&
    data.daily.every(
      (row, i) =>
        row.day === i + 1 &&
        row.active === days[i]?.members &&
        row.added === days[i].additions &&
        row.removed === days[i].removals,
    )
  );
}

export type Mart = z.infer<typeof mart>;

export function useMart(days: Days, report: boolean, state?: string) {
  const [source, setSource] = useState<unknown>(null);
  useEffect(() => {
    if (report) return;
    const controller = new AbortController();
    async function refresh() {
      try {
        const response = await fetch("/rpki-run.json", {
          cache: "no-store",
          signal: controller.signal,
        });
        setSource(response.ok ? await response.json() : null);
      } catch {
        if (!controller.signal.aborted) setSource(null);
      }
    }
    void refresh();
    const timer = setInterval(refresh, state ? 2000 : 10000);
    return () => {
      clearInterval(timer);
      controller.abort();
    };
  }, [report, state]);
  const parsed = mart.safeParse(source ?? recorded);
  return {
    data: parsed.success && matches(parsed.data, days) ? parsed.data : null,
    latest: source != null,
  };
}

export function AirflowLink({ run }: { run?: string }) {
  const graph = new URLSearchParams({ tab: "graph" });
  if (run) graph.set("dag_run_id", run);
  return (
    <a
      href={"http://127.0.0.1:18080/dags/rpki_history/grid?" + graph}
      target="_blank"
      rel="noreferrer"
      className="inline-flex items-center gap-1 text-sm font-medium text-primary hover:underline"
    >
      Open local Airflow graph <ExternalLink aria-hidden className="size-4" />
    </a>
  );
}

export function RpkiMart({
  days,
  selected,
  onSelect,
  report,
}: {
  days: Days;
  selected: string;
  onSelect: (date: string) => void;
  report: boolean;
}) {
  const { data, latest } = useMart(days, report);
  if (!data) {
    return (
      <p role="alert">
        Trino result rejected. Check the independent daily records below.
      </p>
    );
  }
  const chosen = data.daily[days.findIndex((d) => d.date === selected)];
  const stages = [
    ["Bronze · Spark", count(data.messages), "Kafka deliveries"],
    ["Silver · Spark", count(data.silver), "daily rows"],
    ["Gold · Spark", count(data.gold), "distinct authorizations"],
    ["Mart · Trino + dbt", data.daily.length, "days verified"],
  ];
  return (
    <Card>
      <CardHeader>
        <div className="flex flex-wrap items-center justify-between gap-2">
          <CardTitle>How did the routing authorizations change?</CardTitle>
          <Badge variant="outline">
            {latest ? "Latest verified mart" : "Report run"}
          </Badge>
        </div>
        <CardDescription>
          RIPE NCC · 1–14 September 2026 · {data.retries} repeated chunks
          removed by Spark
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-5">
        <div className="flex flex-wrap items-center justify-between gap-2 text-sm">
          <span>Airflow · rpki_history</span>
          {latest ? (
            <AirflowLink run={data.airflow_run} />
          ) : (
            <a
              className="text-primary hover:underline"
              href="/operations/?run=report"
            >
              View report pipeline →
            </a>
          )}
        </div>
        <div className="grid grid-cols-2 gap-3 md:grid-cols-4">
          <div className="col-span-2 border-b-2 border-chart-1 pb-1 text-xs font-medium md:col-span-3">
            1 · kafka_spark_k3s · Write Parquet to MinIO
          </div>
          <div className="col-span-2 border-b-2 border-chart-2 pb-1 text-xs font-medium max-md:row-start-4 md:col-span-1">
            2 · iceberg_trino_dbt · Verify and publish
          </div>
          {stages.map(([label, value, unit], i) => (
            <div
              key={label}
              className={
                "relative rounded-lg border border-primary/25 bg-primary/5 p-3" +
                (i >= 2 ? " max-md:col-span-2" : "")
              }
            >
              <div className="text-xs font-medium">{label}</div>
              <div className="my-1 text-xl font-semibold tabular-nums text-primary">
                {value}
              </div>
              <div className="text-xs text-muted-foreground">{unit}</div>
              {i < 3 && (
                <ArrowRight
                  aria-hidden
                  className="absolute top-1/2 -right-4 hidden size-5 -translate-y-1/2 rounded-full bg-background text-primary md:block"
                />
              )}
            </div>
          ))}
        </div>
        <div className="flex flex-wrap items-baseline justify-between gap-2 text-sm">
          <strong>
            Sep {chosen.day} · {count(chosen.active)} active
          </strong>
          {chosen.day === 1 ? (
            <span>Baseline observation</span>
          ) : (
            <div className="flex flex-wrap gap-3 font-medium tabular-nums">
              <span className="text-primary">+{chosen.added} added</span>
              <span className="text-warning">−{chosen.removed} removed</span>
              <span>Net {chosen.added! - chosen.removed!}</span>
            </div>
          )}
        </div>
        <div
          className="flex gap-1"
          role="group"
          aria-label="Select a day to inspect additions and removals"
        >
          {data.daily.map(({ day, added, removed }, i) => (
            <button
              key={day}
              type="button"
              aria-pressed={chosen.day === day}
              aria-label={
                day === 1
                  ? "September 1, baseline"
                  : `September ${day}, ${added} added, ${removed} removed`
              }
              onClick={() => onSelect(days[i].date)}
              className="min-w-0 flex-1 cursor-pointer rounded-sm text-xs tabular-nums hover:bg-muted aria-pressed:bg-primary/10 aria-pressed:font-bold aria-pressed:text-primary"
            >
              <span className="flex h-24 items-end justify-center border-b border-foreground/30">
                <span
                  className="w-1/2 rounded-t-sm bg-chart-1"
                  style={{ height: (added ?? 0) / 10 }}
                />
              </span>
              <span className="flex h-18 justify-center">
                <span
                  className="w-1/2 rounded-b-sm bg-chart-2"
                  style={{ height: (removed ?? 0) / 10 }}
                />
              </span>
              <span className="block pb-1">{day}</span>
            </button>
          ))}
        </div>
        <div className="flex flex-wrap justify-between gap-2 text-xs text-muted-foreground">
          <span>
            {data.tests} dbt checks · SQLite totals matched · Test copy restored{" "}
            {data.rollback.join(" → ")}
          </span>
          <span className="break-all">Trino query {data.query_id}</span>
        </div>
      </CardContent>
    </Card>
  );
}
