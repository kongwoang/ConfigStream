"use client";

import { useEffect, useState } from "react";
import { z } from "zod";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card";

const stage = z.object({
  stage: z.enum(["kafka", "after_commit", "stream", "verified"]),
  seconds: z.number().nonnegative(),
  acknowledged: z.number().int().positive().optional(),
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
  status: z.enum([
    "preparing",
    "seed",
    "fail-stream",
    "stream",
    "batch",
    "restoring",
    "verified",
    "failed",
  ]),
  stages: z.array(stage).max(4),
});

export function RecoveryRun() {
  const [run, setRun] = useState<z.infer<typeof schema> | null>(null);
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
      if (active) timer = setTimeout(refresh, 5000);
    }
    void refresh();
    return () => {
      active = false;
      clearTimeout(timer);
    };
  }, []);
  if (!run) return null;
  const [seed, fault, restart, batch] = run.stages;
  const valid =
    seed?.stage === "kafka" &&
    fault?.stage === "after_commit" &&
    restart?.stage === "stream" &&
    batch?.stage === "verified" &&
    batch.exact_projection === "PASS" &&
    seed.acknowledged &&
    fault.query_id &&
    fault.manifest_sha256 &&
    fault.checkpoint_ack === false &&
    batch.commit?.checkpoint_ack &&
    batch.commit.query_id === batch.query_id &&
    fault.query_id === restart.query_id &&
    restart.query_id === batch.query_id &&
    fault.manifest_sha256 === batch.commit.manifest_sha256 &&
    batch.raw_rows === seed.acknowledged &&
    batch.offsets === batch.raw_rows &&
    batch.snapshots === 2 &&
    batch.adjacent_diffs === 1;
  const state =
    run.status === "verified"
      ? valid
        ? "Recovery verified"
        : "Inconsistent result"
      : run.status === "failed"
        ? "Run stopped"
        : "Last step · " + run.status;
  const steps = [
    [
      "Kafka",
      seed && seed.acknowledged?.toLocaleString("en-US") + " deliveries",
    ],
    ["Spark driver", fault && "Stopped after commit"],
    ["Checkpoint", restart && "Stream resumed"],
    [
      "MinIO readback",
      batch &&
        batch.snapshots + " versions · " + batch.adjacent_diffs + " diff",
    ],
  ];
  return (
    <Card>
      <CardHeader>
        <CardTitle>K3s replay · {state}</CardTitle>
        <CardDescription>
          Recorded stage results · {run.run_id} ·{" "}
          {new Date(run.updated_at).toISOString()} · isolated test data
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-4 text-sm">
        <ol className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
          {steps.map(([title, detail], i) => (
            <li key={title} className="rounded-lg bg-muted p-3">
              <div className="text-muted-foreground">
                {i + 1}. {title}
              </div>
              <div className="font-semibold">{detail ?? "Awaiting result"}</div>
              {run.stages[i] && (
                <span className="tabular-nums">
                  {run.stages[i].seconds.toFixed(2)} s
                </span>
              )}
            </li>
          ))}
        </ol>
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
      </CardContent>
    </Card>
  );
}
