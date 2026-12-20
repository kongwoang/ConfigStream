"use client";

import { useEffect, useState } from "react";
import { loadCatalog, probeHealth } from "@/lib/api/client";
import { RpkiFlow } from "@/components/dashboard/rpki-flow";
import { RpkiMart } from "@/components/dashboard/rpki-mart";
import { RecoveryRun } from "@/components/dashboard/recovery-run";
import { AppSidebar } from "@/components/dashboard/app-sidebar";
import { SiteHeader } from "@/components/dashboard/site-header";
import {
  SectionCards,
  type MetricCard,
} from "@/components/dashboard/section-cards";
import { ChartAreaInteractive } from "@/components/dashboard/chart-area-interactive";
import { ObservationChart } from "@/components/dashboard/observation-chart";
import guard from "@/public/research/guard.json";
import { DataTable } from "@/components/dashboard/data-table";
import { InfrastructureHistory } from "@/components/dashboard/infrastructure-history";
import { LocalTools } from "@/components/dashboard/local-tools";
import { SidebarInset, SidebarProvider } from "@/components/ui/sidebar";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  CardDescription,
} from "@/components/ui/card";
import { Button } from "@/components/ui/button";
import { Tabs, TabsList, TabsTrigger, TabsContent } from "@/components/ui/tabs";
import { Skeleton } from "@/components/ui/skeleton";
import {
  count,
  bytes,
  seconds,
  percentSaving,
  sourceUrl,
} from "@/lib/formatting";
import type { Catalog, EvidenceRow } from "@/lib/schemas/catalog";

export type Screen =
  | "overview"
  | "history"
  | "rpki"
  | "ris"
  | "dns"
  | "experiments"
  | "operations";
const titles: Record<Screen, string> = {
  overview: "Overview",
  history: "Infrastructure History",
  rpki: "RPKI States",
  ris: "RIS Events",
  dns: "DNS Measurements",
  experiments: "Experiments",
  operations: "Pipeline & Operations",
};
function row(
  id: string,
  label: string,
  unit: string,
  scope: string,
  status: string,
  artifact: string,
  details: Record<string, unknown>,
  source = "ACCEPTED REAL-SOURCE AGGREGATE",
): EvidenceRow {
  return {
    id,
    label,
    unit,
    scope,
    status,
    artifact,
    details,
    source,
  };
}
function Details({
  title,
  children,
}: {
  title: string;
  children: React.ReactNode;
}) {
  return (
    <details className="rounded-lg border bg-card px-4 text-sm">
      <summary className="cursor-pointer py-3 font-medium hover:text-primary">
        {title}
      </summary>
      <div className="space-y-4 border-t py-4">{children}</div>
    </details>
  );
}

export function Dashboard({ screen }: { screen: Screen }) {
  const [catalog, setCatalog] = useState<Catalog | null>(null);
  const [error, setError] = useState("");
  const [attempt, setAttempt] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    setCatalog(null);
    setError("");
    loadCatalog(controller.signal)
      .then(setCatalog)
      .catch((reason) => {
        if (!controller.signal.aborted) setError(reason.message);
      });
    return () => controller.abort();
  }, [attempt]);
  const params = new URLSearchParams(catalog ? window.location.search : "");
  const report = params.get("run") === "report";
  return (
    <SidebarProvider
      style={
        {
          "--sidebar-width": "14rem",
        } as React.CSSProperties
      }
    >
      <AppSidebar report={report} />
      <SidebarInset className="min-w-0">
        <SiteHeader title={titles[screen]} />
        <div className="flex flex-1 flex-col">
          <div className="@container/main flex flex-1 flex-col gap-2">
            <div className="mx-auto w-full max-w-screen-2xl px-4 py-4 lg:px-6 lg:py-5">
              {error ? (
                <div
                  role="alert"
                  className="mx-4 rounded-lg border p-6 lg:mx-6"
                >
                  <h2 className="font-semibold">Evidence unavailable</h2>
                  <p className="mt-2 text-sm">{error}</p>
                  <Button
                    className="mt-4"
                    variant="outline"
                    onClick={() => setAttempt(attempt + 1)}
                  >
                    Retry evidence
                  </Button>
                </div>
              ) : !catalog ? (
                <div className="space-y-4 px-4 lg:px-6" role="status">
                  <p className="text-sm text-muted-foreground">
                    Loading dashboard…
                  </p>
                  <Skeleton className="h-36" />
                  <Skeleton className="h-64" />
                </div>
              ) : (
                <Content
                  screen={screen}
                  catalog={catalog}
                  report={report}
                  router={params.get("flow") === "router"}
                />
              )}
            </div>
          </div>
        </div>
      </SidebarInset>
    </SidebarProvider>
  );
}

function ApiCheck() {
  const [health, setHealth] = useState<{
    status: string;
    timestamp: string;
  } | null>(null);
  const [probing, setProbing] = useState(false);
  useEffect(() => {
    if (!health || health.status !== "READY") return;
    const timer = setTimeout(
      () =>
        setHealth((previous) =>
          previous ? { ...previous, status: "STALE" } : null,
        ),
      60000,
    );
    return () => clearTimeout(timer);
  }, [health?.timestamp, health?.status]);
  return (
    <div className="flex flex-wrap items-center gap-3 text-xs text-muted-foreground">
      <Button
        size="sm"
        variant="outline"
        disabled={probing}
        onClick={async () => {
          setProbing(true);
          setHealth(null);
          try {
            setHealth(await probeHealth());
          } finally {
            setProbing(false);
          }
        }}
      >
        {probing ? "Checking…" : "Check API now"}
      </Button>
      <span role="status">
        {health &&
          `${health.status === "STALE" ? "STALE previous probe" : `LIVE ${health.status}`} · ${health.timestamp}`}
      </span>
    </div>
  );
}

function Content({
  screen,
  catalog,
  report,
  router,
}: {
  screen: Screen;
  catalog: Catalog;
  report: boolean;
  router: boolean;
}) {
  const [selectedDay, setSelectedDay] = useState(
    catalog.rpki_days.at(-1)?.date ?? "",
  );
  const evidence = (artifact: string, label = "Source evidence") => (
    <a
      className="text-xs underline underline-offset-4"
      href={sourceUrl(catalog.artifact_commit, artifact)}
      target="_blank"
      rel="noopener noreferrer"
    >
      {label}
    </a>
  );
  const table = (data: EvidenceRow[], title: string) => (
    <DataTable data={data} title={title} commit={catalog.artifact_commit} />
  );
  let cards: MetricCard[] = [];
  let body: React.ReactNode;
  if (screen === "overview") {
    const units = {
      Terraform: "Git versions",
      RPKI: "daily snapshots",
      RIS: "routing events",
      DNS: "measurements",
    };
    body = (
      <>
        <RpkiFlow days={catalog.rpki_days} report={report} compact />
        <RecoveryRun report={report} compact />
        <SectionCards
          cards={catalog.domains.map(({ name, count }) => ({
            label: name,
            value: count,
            unit: units[name],
          }))}
        />
        <Details title="Data sources">
          <div className="grid gap-4 sm:grid-cols-2">
            {catalog.attribution.map((source) => (
              <div key={source.name}>
                <a
                  className="font-medium text-primary underline"
                  href={source.url}
                  target="_blank"
                  rel="noopener noreferrer"
                >
                  {source.name}
                </a>
                <p className="mt-1 text-xs text-muted-foreground">
                  {source.scope}
                </p>
              </div>
            ))}
          </div>
          <p className="text-xs text-muted-foreground">
            Verified evidence export · {catalog.generated_at} ·{" "}
            {catalog.artifact_commit.slice(0, 12)}
          </p>
        </Details>
      </>
    );
  } else if (screen === "operations") {
    body = (
      <>
        <nav
          aria-label="Pipeline views"
          className="flex flex-wrap items-center justify-between gap-3"
        >
          <div className="inline-flex rounded-lg bg-muted p-1">
            {["RPKI pipeline", "Router recovery"].map((label, i) => (
              <Button
                key={label}
                asChild
                size="sm"
                variant="ghost"
                className="aria-[current=page]:bg-card aria-[current=page]:text-primary aria-[current=page]:shadow-xs"
              >
                <a
                  aria-current={router === (i === 1) ? "page" : undefined}
                  href={`/operations/?flow=${i === 1 ? "router" : "rpki"}${report ? "&run=report" : ""}`}
                >
                  {label}
                </a>
              </Button>
            ))}
          </div>
          <div className="flex flex-wrap items-center gap-3">
            {!report && <ApiCheck />}
            <Button asChild variant="outline" size="sm">
              <a
                href={`/operations/?flow=${router ? "router" : "rpki"}${report ? "" : "&run=report"}`}
              >
                {report ? "Use latest run" : "Use report run"}
              </a>
            </Button>
          </div>
        </nav>
        <LocalTools router={router} />
        {router ? (
          <RecoveryRun report={report} />
        ) : (
          <RpkiFlow days={catalog.rpki_days} report={report} />
        )}
      </>
    );
  } else if (screen === "history") {
    body = <InfrastructureHistory commit={catalog.artifact_commit} />;
  } else if (screen === "rpki") {
    body = (
      <>
        <RpkiMart
          report={report}
          days={catalog.rpki_days}
          selected={selectedDay}
          onSelect={setSelectedDay}
        />
        <Details title="Daily records">
          {table(
            catalog.rpki_days.map((day) =>
              row(
                day.observation_id,
                day.date,
                `${count(day.members)} members`,
                "ripencc.tal",
                day.status,
                day.artifact,
                {
                  ...day,
                  interpretation:
                    "Observed authorization memberships; additions/removals are not administrator operations.",
                },
              ),
            ),
            "Complete daily observations",
          )}
        </Details>
      </>
    );
  } else if (screen === "ris") {
    const summary = catalog.ris_summary;
    cards = [
      { label: "Routing events", value: Number(summary.occurrences) },
      { label: "Announcements", value: Number(summary.announcements) },
      { label: "Withdrawals", value: Number(summary.withdrawals) },
      { label: "Excluded records", value: Number(summary.exclusions) },
    ];
    body = (
      <>
        <ChartAreaInteractive minutes={catalog.ris_minutes} />
        <Details title="Event records">
          <Tabs defaultValue="minutes">
            <TabsList className="max-sm:grid max-sm:h-auto! max-sm:w-full">
              <TabsTrigger value="minutes">Source minutes</TabsTrigger>
              <TabsTrigger value="fixtures">Event identities</TabsTrigger>
            </TabsList>
            <TabsContent value="minutes" className="mt-4">
              {table(
                catalog.ris_minutes.map((minute) =>
                  row(
                    minute.time,
                    `${minute.time.slice(11, 16)} UTC`,
                    `${count(minute.occurrences)} occurrences`,
                    "rrc00 · 2026-09-01",
                    "ACCEPTED",
                    minute.artifact,
                    minute,
                  ),
                ),
                "Events per minute",
              )}
            </TabsContent>
            <TabsContent value="fixtures" className="mt-4">
              <p className="mb-4 text-sm text-muted-foreground">
                Four routing events share two fingerprints. Distinct offsets
                still identify separate events.
              </p>
              {table(
                catalog.ris_fixture.map((item) =>
                  row(
                    item.id,
                    `${item.action} · ${item.prefix}`,
                    `offset ${item.offset}, ordinal ${item.ordinal}`,
                    "Owned MRT fixture",
                    "DISTINCT OCCURRENCE",
                    item.artifact,
                    item,
                    item.evidence,
                  ),
                ),
                "Example events",
              )}
            </TabsContent>
          </Tabs>
        </Details>
      </>
    );
  } else if (screen === "dns") {
    const comparison = catalog.dns_comparison;
    cards = [
      { label: "Seen on both days", value: Number(comparison.common_groups) },
      {
        label: "Different addresses",
        value: Number(comparison.changed_groups),
      },
      {
        label: "Missing on day two",
        value: Number(comparison.no_longer_observed_groups),
      },
    ];
    body = (
      <>
        <ObservationChart
          title="Observed DNS address groups"
          description="OpenINTEL · .li zone · 1–2 September 2026"
          points={catalog.dns_days.map((day) => ({
            date: String(day.date),
            value: Number(day.groups),
          }))}
          unit="address groups"
          caption="Differing observed addresses do not prove authoritative DNS edits. A missing observation does not imply deletion."
        />
        <Details title="Measurement details">
          <p>
            {count(Number(comparison.added_values))} added values ·{" "}
            {count(Number(comparison.removed_values))} removed values. The
            resolver location was not verified.
          </p>
          {table(
            catalog.dns_days.map((day) =>
              row(
                String(day.date),
                String(day.date),
                `${count(Number(day.rows))} raw measurements`,
                "Two selected .li objects",
                "ENTITY COVERAGE UNKNOWN",
                String(day.artifact),
                {
                  ...day,
                  timestamp_encoding: "epoch millisecond",
                  source_precision: "second",
                  worker_qualification:
                    "Recorded worker IDs do not prove stable resolver/vantage",
                  proven_empty_evidence:
                    "No real proven-empty measurements established",
                },
              ),
            ),
            "Selected DNS object accounting",
          )}
        </Details>
      </>
    );
  } else {
    const baseline = Number(
      catalog.representations.find((item) => item.mode === "R1")!.bytes,
    );
    const storage = catalog.representations.map((item) => ({
      label:
        item.mode === "R1"
          ? "Full snapshots"
          : item.mode === "R2"
            ? "Baseline + deltas"
            : "Weekly checkpoints + deltas",
      value: Number(item.bytes),
      baselinePercent: (100 * Number(item.bytes)) / baseline,
      unit: "bytes · 14 RPKI days",
    }));
    body = (
      <Tabs defaultValue="storage">
        <TabsList className="max-sm:grid max-sm:h-auto! max-sm:w-full">
          <TabsTrigger value="storage">Storage & queries</TabsTrigger>
          <TabsTrigger value="processing">Matched processing</TabsTrigger>
          <TabsTrigger value="findings">Negative findings</TabsTrigger>
        </TabsList>
        <TabsContent value="storage" className="mt-4 space-y-4">
          <SectionCards cards={storage} />
          <p className="text-sm">
            All three formats reconstruct the same 14 days. The bars compare
            analytical files only.
          </p>
          <Details title="Storage and query measurements">
            {table(
              catalog.representations.map((item) =>
                row(
                  String(item.mode),
                  String(item.mode),
                  bytes(Number(item.bytes)),
                  `14 RPKI days · all-in component median ${count(Number(item.all_in_bytes))} bytes`,
                  "EXACT RECONSTRUCTION",
                  String(item.artifact),
                  {
                    analytical_bytes: item.bytes,
                    analytical_saving_percent: percentSaving(
                      baseline,
                      Number(item.bytes),
                    ).toFixed(2),
                    all_in_component_median_bytes: item.all_in_bytes,
                    all_in_artifact: item.all_in_artifact,
                    accounting:
                      "Shared source counted once; deployed Kafka/checkpoint costs require their separate storage inventory",
                  },
                ),
              ),
              "RPKI representation costs",
            )}
            {table(
              catalog.queries.map((item) =>
                row(
                  `${item.mode}-${item.query}`,
                  `${item.mode} · ${String(item.query).replaceAll("_", " ")}`,
                  `${seconds(Number(item.median))} median · ${seconds(Number(item.minimum))}–${seconds(Number(item.maximum))} range`,
                  "Three build medians; warm cycles; OS cache uncontrolled",
                  String(item.status),
                  String(item.artifact),
                  item,
                ),
              ),
              "Registered reconstruction/query measurements",
            )}
          </Details>
        </TabsContent>
        <TabsContent value="processing" className="mt-4 space-y-4">
          <p className="text-sm text-muted-foreground">
            B0 writes Parquet directly. B2 uses Spark batch and B3 adds Kafka.
            Each ran three times on the same normalized input.
          </p>
          {catalog.processing.length > 0 ? (
            table(
              catalog.processing.map((item) =>
                row(
                  `${item.workload}-${item.mode}-${item.repetition}`,
                  `${String(item.workload).toUpperCase()} · ${item.mode} · repeat ${item.repetition}`,
                  seconds(Number(item.seconds)),
                  `${count(Number(item.rows))} normalized rows`,
                  String(item.status),
                  String(item.artifact),
                  item,
                  "MEASURED NORMALIZED-CORE EXPERIMENT",
                ),
              ),
              "Matched normalized-core trials",
            )
          ) : (
            <p className="rounded-lg border border-dashed px-4 py-3 text-sm text-muted-foreground">
              No matched normalized-core receipt is retained in the final
              branch.
            </p>
          )}
        </TabsContent>
        <TabsContent value="findings" className="mt-4 space-y-4">
          <ObservationChart
            title="Why Spark recovery stopped"
            description={`Recorded run ${guard.run_id} · ${count(guard.deliveries)} deliveries · Host swap-out rate by elapsed time`}
            points={guard.elapsed_s.map((s, i) => ({
              date: s + "s",
              value: guard.swapout_mib_s[i],
            }))}
            unit="MiB/s"
            threshold={guard.threshold_mib_s}
            caption={`Three readings over the limit stopped the restart. With monitoring paused, the same load passed all ${guard.retry.dbt_tests} dbt checks. Swap reflects the whole host.`}
          />
          <Details title="Other findings">
            <p>
              We did not replay the full RIS hour at the original arrival rate.
            </p>
            {catalog.negative_findings.map((item) => (
              <Card key={String(item.label)}>
                <CardHeader>
                  <CardTitle>{String(item.label)}</CardTitle>
                  <CardDescription>
                    {item.value === null
                      ? String(item.unit)
                      : `${count(Number(item.value))} ${item.unit}`}
                  </CardDescription>
                </CardHeader>
                <CardContent className="space-y-3 text-sm">
                  <p>{String(item.qualifier)}</p>
                  {evidence(String(item.artifact))}
                </CardContent>
              </Card>
            ))}
          </Details>
        </TabsContent>
      </Tabs>
    );
  }
  return (
    <div className="space-y-4" data-screen={screen}>
      {cards.length > 0 && <SectionCards cards={cards} />}
      {body}
    </div>
  );
}
