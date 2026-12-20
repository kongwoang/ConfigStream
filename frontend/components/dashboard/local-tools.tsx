"use client";

import { useEffect, useState } from "react";
import { Activity, ExternalLink, Gauge, Workflow } from "lucide-react";

const AIRFLOW = "http://127.0.0.1:18080";
const GRAFANA = "http://127.0.0.1:13001/d/configstream";
const PROMETHEUS = "http://127.0.0.1:19090/graph";

function externalLink(href: string, label: string, Icon: typeof Workflow) {
  return (
    <a
      href={href}
      target="_blank"
      rel="noreferrer"
      className="inline-flex items-center gap-1.5 rounded-md border bg-card px-2.5 py-1.5 font-medium text-primary transition-colors hover:bg-primary/5"
    >
      <Icon aria-hidden className="size-4" />
      {label}
      <ExternalLink aria-hidden className="size-3.5 opacity-70" />
    </a>
  );
}

export function LocalTools({ router }: { router: boolean }) {
  const [local, setLocal] = useState(false);

  useEffect(() => {
    setLocal(
      location.port === "13000" &&
        ["localhost", "127.0.0.1"].includes(location.hostname),
    );
  }, []);

  if (!local) return null;

  const dag = router ? "configstream" : "rpki_history";
  const graph = `${AIRFLOW}/dags/${dag}/grid?tab=graph`;

  return (
    <section
      aria-label="Local services"
      className="flex flex-wrap items-center gap-2 rounded-lg border bg-muted/30 px-3 py-2 text-sm"
    >
      <span className="mr-1 font-medium">Local tools</span>
      <span className="mr-1 text-xs text-muted-foreground">127.0.0.1</span>
      {externalLink(graph, "Airflow graph", Workflow)}
      {externalLink(GRAFANA, "Grafana", Gauge)}
      {externalLink(PROMETHEUS, "Prometheus", Activity)}
    </section>
  );
}
