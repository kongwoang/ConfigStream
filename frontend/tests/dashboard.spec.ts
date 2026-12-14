import { test, expect } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";

test.beforeEach(async ({ page }) => {
  await page.route("**/control/*", (route) =>
    route.fulfill({ body: "null", contentType: "application/json" }),
  );
  await page.route("**/api/v1/**", async (route) => {
    const url = new URL(route.request().url());
    let items: Record<string, unknown>[] = [];
    if (
      url.pathname.endsWith("snapshots") &&
      (!url.searchParams.get("asset_id") ||
        url.searchParams.get("asset_id") === "k8s-owned-router")
    )
      items = [1, 2].map((version) => ({
        snapshot_id: `k8s-owned-v${version}`,
        asset_id: "k8s-owned-router",
        version,
        event_time: "2026-01-01T00:00:00Z",
        ingest_time: "2026-01-01T00:00:00Z",
        raw_hash: "a".repeat(64),
        normalized_hash: "b".repeat(64),
        normalization_version: "text-v1",
      }));
    await route.fulfill({
      json: { items, count: items.length, has_more: false, next_cursor: null },
    });
  });
  await page.route("**/readyz", (route) =>
    route.fulfill({ json: { status: "ok" } }),
  );
});

const routes: [[string, string], ...[string, string][]] = [
  ["/", "Overview"],
  ["/history/", "Infrastructure History"],
  ["/rpki/", "RPKI States"],
  ["/ris/", "RIS Events"],
  ["/dns/", "DNS Measurements"],
  ["/experiments/", "Experiments"],
  ["/operations/", "Pipeline & Operations"],
];
test("static routes support bodyless HEAD and reject writes", async ({
  request,
}) => {
  const head = await request.head("/");
  expect(head.status()).toBe(200);
  expect(await head.body()).toHaveLength(0);
  expect(head.headers()["content-type"]).toContain("text/html");
  const write = await request.post("/");
  expect(write.status()).toBe(405);
  const rejected = await request.post("/control/rpki", {
    headers: { Origin: "https://example.org", "X-ConfigStream": "run" },
    data: {},
  });
  expect([403, 405]).toContain(rejected.status());
});
for (const [path, title] of routes) {
  test(`${title} navigation, evidence and accessibility`, async ({ page }) => {
    await page.goto(path);
    await expect(
      page.getByRole("heading", { name: title, exact: true }),
    ).toBeVisible();
    await expect(page.locator("[data-screen]")).toBeVisible();
    const result = await new AxeBuilder({ page })
      .withTags(["wcag2a", "wcag2aa", "wcag21a", "wcag21aa"])
      .analyze();
    expect(result.violations).toEqual([]);
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth > innerWidth,
      ),
    ).toBe(false);
  });
}
test("mobile sidebar changes route and closes sheet", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/");
  await page.getByRole("button", { name: "Toggle Sidebar" }).click();
  await page.getByRole("dialog").getByText("More analysis").click();
  await page
    .getByRole("dialog")
    .getByRole("link", { name: "DNS Measurements" })
    .click();
  await expect(
    page.getByRole("heading", { name: "DNS Measurements", exact: true }),
  ).toBeVisible();
  await expect(page.getByRole("dialog")).toHaveCount(0);
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth > innerWidth,
    ),
  ).toBe(false);
});
test("tablet overview retains bounded layout", async ({ page }) => {
  await page.setViewportSize({ width: 768, height: 1024 });
  await page.goto("/");
  await expect(page.locator("[data-screen]")).toBeVisible();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth > innerWidth,
    ),
  ).toBe(false);
});
test("complete table filtering, sorting and pagination", async ({ page }) => {
  await page.goto("/rpki/");
  await expect(page.getByRole("table")).toHaveCount(0);
  await page.getByText("Daily records").click();
  await expect(
    page.getByRole("heading", { name: "Complete daily observations" }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Record", exact: true }).click();
  await page
    .getByRole("button", { name: "Next page of Complete daily observations" })
    .click();
  await expect(page.getByText(/Page 2 of 2/)).toBeVisible();
  await page.getByLabel("Search records", { exact: true }).fill("2026-09-14");
  await expect(
    page.getByRole("button", { name: "2026-09-14", exact: true }),
  ).toBeVisible();
  await page
    .getByLabel("Search records", { exact: true })
    .fill("absent-entity");
  await expect(page.getByText(/No matching evidence/)).toBeVisible();
});
test("source day and source-minute range filters work", async ({ page }) => {
  await page.goto("/rpki/");
  await page.getByRole("button", { name: "September 1, baseline" }).click();
  await expect(page.getByText("Baseline observation")).toBeVisible();
  await expect(page.getByText("Sep 1 · 360,226 active")).toBeVisible();
  await expect(page.getByText(/Net -?\d/)).toHaveCount(0);
  await page.goto("/ris/");
  await page.getByLabel("RIS time window").click();
  await page.getByRole("option", { name: "First 5 minutes" }).click();
  await expect(page.getByLabel("RIS time window")).toContainText(
    "First 5 minutes",
  );
  await page.locator(".recharts-wrapper").first().hover();
  await expect(page.locator(".recharts-tooltip-wrapper").first()).toBeVisible();
});
test("configuration search applies server-side asset and date bounds", async ({
  page,
}) => {
  await page.goto("/history/");
  await expect(
    page.getByRole("button", { name: "k8s-owned-v1", exact: true }),
  ).toBeVisible();
  await page
    .getByLabel("Asset ID (exact match)")
    .fill("unobserved-owned-asset");
  await page.getByLabel("From UTC date").fill("2026-01-01");
  const request = page.waitForRequest(
    (req) =>
      req.url().includes("asset_id=unobserved-owned-asset") &&
      req.url().includes("start="),
  );
  await page.getByRole("button", { name: "Apply filters" }).click();
  await request;
  await expect(page.getByText(/No matching evidence/)).toBeVisible();
});
test("server cursor pagination is honored", async ({ page }) => {
  await page.goto("/history/");
  await expect(page.getByLabel("Search records", { exact: true })).toHaveCount(
    0,
  );
  await page.unroute("**/api/v1/**");
  await page.route("**/api/v1/**", (route) => {
    const second = new URL(route.request().url()).searchParams.has("cursor");
    return route.fulfill({
      json: {
        items: [
          {
            snapshot_id: second ? "owned-last" : "owned-first",
            asset_id: "k8s-owned-router",
            version: second ? 11 : 1,
          },
        ],
        count: 1,
        has_more: !second,
        next_cursor: second ? null : "owned-cursor",
      },
    });
  });
  await page.goto("/history/");
  await page.getByRole("button", { name: "Next server page" }).click();
  await expect(
    page.getByRole("button", { name: "owned-last", exact: true }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Previous server page" }).click();
  await expect(
    page.getByRole("button", { name: "owned-first", exact: true }),
  ).toBeVisible();
});
test("alerts sharing a snapshot retain their own identities and details", async ({
  page,
}) => {
  await page.route("**/api/v1/alerts?*", (route) =>
    route.fulfill({
      json: {
        items: ["logging-disabled", "telnet-enabled"].map((rule) => ({
          schema_version: "1.0",
          alert_id: `alert-${rule}`,
          asset_id: "k8s-owned-router",
          snapshot_id: "shared-snapshot",
          rule_id: rule,
          severity: "high",
          message: `Detected ${rule}`,
          created_at: "2026-10-19T00:00:00Z",
        })),
        count: 2,
        has_more: false,
        next_cursor: null,
      },
    }),
  );
  await page.goto("/history/");
  await page.getByRole("tab", { name: "Alerts", exact: true }).click();
  for (const rule of ["logging-disabled", "telnet-enabled"]) {
    await page
      .getByRole("button", { name: `alert-${rule}`, exact: true })
      .click();
    await expect(page.getByRole("dialog")).toContainText(`Detected ${rule}`);
    await expect(page.getByRole("dialog")).toContainText("shared-snapshot");
    await page.keyboard.press("Escape");
  }
  await expect(
    page.getByRole("button", { name: "shared-snapshot", exact: true }),
  ).toHaveCount(0);
});
test("owned source identity detail and keyboard close", async ({
  page,
  context,
}) => {
  await context.grantPermissions(["clipboard-read", "clipboard-write"]);
  await page.goto("/ris/");
  await page.getByText("Event records").click();
  await page.getByRole("tab", { name: "Event identities" }).click();
  await page
    .getByRole("button", { name: /announcement.*192/ })
    .first()
    .click();
  await expect(page.getByRole("dialog")).toContainText(
    "PROJECT-OWNED DEMO FIXTURE",
  );
  await page.getByRole("button", { name: "Copy safe identifier" }).click();
  await expect(
    page.getByRole("button", { name: "Copied", exact: true }),
  ).toBeVisible();
  expect(
    (await page.evaluate(() => navigator.clipboard.readText())).length,
  ).toBe(64);
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toHaveCount(0);
});

test("live metadata never inherits the owned fixture provenance", async ({
  page,
}) => {
  await page.route("**/api/v1/**", (route) =>
    route.fulfill({
      json: {
        items: [
          {
            snapshot_id: "external-snapshot",
            asset_id: "external-router",
            version: 1,
          },
        ],
        count: 1,
        has_more: false,
        next_cursor: null,
      },
    }),
  );
  await page.goto("/history/");
  await page
    .getByRole("button", { name: "external-snapshot", exact: true })
    .click();
  await expect(page.getByRole("dialog")).toContainText(
    "PROVENANCE NOT VERIFIED",
  );
  await expect(page.getByRole("dialog")).not.toContainText(
    "PROJECT-OWNED DEMO FIXTURE",
  );
  await expect(
    page
      .getByRole("dialog")
      .getByRole("link", { name: "Open source evidence" }),
  ).toHaveCount(0);
});
test("DNS qualifiers and unexecuted H3 remain explicit", async ({ page }) => {
  await page.goto("/dns/");
  await expect(
    page.getByText(
      /Differing observed addresses do not prove authoritative DNS edits/,
    ),
  ).toBeVisible();
  await page.getByText("Measurement details").click();
  await expect(page.getByText(/ENTITY COVERAGE UNKNOWN/).first()).toBeVisible();
  expect(await page.locator("main").innerText()).not.toMatch(
    /4,091 DNS configuration changes|676 DNS deletions/,
  );
  await page.goto("/experiments/");
  await page.getByRole("tab", { name: "Negative findings" }).click();
  await page.getByText("Other findings").click();
  await expect(
    page.getByText(/did not replay the full RIS hour/),
  ).toBeVisible();
  await expect(
    page.getByText("2,207,468 additional bytes", { exact: true }),
  ).toBeVisible();
});
test("missing and corrupt evidence fail closed and retry", async ({ page }) => {
  await page.route("**/research/v1/catalog.json", (route) =>
    route.fulfill({ status: 503, body: "missing" }),
  );
  await page.goto("/");
  await expect(
    page.getByRole("heading", { name: "Evidence unavailable" }),
  ).toBeVisible();
  await expect(page.getByText("4,725,156", { exact: true })).toHaveCount(0);
  await page.unroute("**/research/v1/catalog.json");
  await page.getByRole("button", { name: "Retry evidence" }).click();
  await expect(page.getByText("4,725,156", { exact: true })).toBeVisible();
  await page.route("**/research/v1/catalog.json", (route) =>
    route.fulfill({ json: { schema_version: "dashboard-1" } }),
  );
  await page.reload();
  await expect(page.locator("main").getByRole("alert")).toContainText(
    "checksum mismatch",
  );
});
test("fresh API health and API failure do not display previous success", async ({
  page,
}) => {
  await page.goto("/operations/");
  await page.getByRole("button", { name: "Check API now" }).click();
  await expect(page.getByRole("status")).toContainText("LIVE READY");
  await page.unroute("**/readyz");
  await page.route("**/readyz", (route) =>
    route.fulfill({ status: 503, body: "down" }),
  );
  await page.getByRole("button", { name: "Check API now" }).click();
  await expect(page.getByRole("status")).toContainText("LIVE UNAVAILABLE");
  await page.goto("/history/");
  await page.unroute("**/api/v1/**");
  await page.route("**/api/v1/**", (route) =>
    route.fulfill({ status: 503, body: "down" }),
  );
  await page.getByRole("button", { name: "Apply filters" }).click();
  await expect(page.locator("main").getByRole("alert")).toContainText(
    "metadata unavailable",
  );
});
test("navigation and console remain clean", async ({ page }) => {
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("console", (message) => {
    if (message.type() === "error") errors.push(message.text());
  });
  await page.goto("/");
  for (const [, title] of routes.slice(1)) {
    if (title === "RIS Events") await page.getByText("More analysis").click();
    await page.getByRole("link", { name: title, exact: true }).click();
    await expect(
      page.getByRole("heading", { name: title, exact: true }),
    ).toBeVisible();
    await expect(page.locator("[data-screen]")).toBeVisible();
  }
  expect(errors).toEqual([]);
});

test("health becomes stale at the declared freshness boundary", async ({
  page,
}) => {
  await page.clock.install();
  await page.goto("/operations/");
  await page.getByRole("button", { name: "Check API now" }).click();
  await expect(page.getByRole("status")).toContainText("LIVE READY");
  await page.clock.fastForward(61000);
  await expect(page.getByRole("status")).toContainText("STALE previous probe");
});

test("replay shows a verified readback and detects a changed manifest", async ({
  page,
}) => {
  const { readFile } = await import("node:fs/promises");
  const data = JSON.parse(
    await readFile("../workloads/results/milestone/recovery-3000.json", "utf8"),
  );
  await page.route("**/demo-run.json", (route) =>
    route.fulfill({ json: data }),
  );
  await page.goto("/operations/?flow=router");
  await expect(
    page.getByText("Router recovery · Recovery verified"),
  ).toBeVisible();
  await expect(page.getByText("3,000 deliveries")).toBeVisible();
  await page.getByText("Recovery timing and checks").click();
  await page.getByText("Compare commit evidence").click();
  await expect(
    page.getByText("Before · " + data.stages[1].manifest_sha256),
  ).toBeVisible();
  data.stages[3].commit.manifest_sha256 = "0".repeat(64);
  await page.reload();
  await expect(
    page.getByText("Router recovery · Inconsistent result"),
  ).toBeVisible();
  await expect(page.getByText(/Manifest SHA-256 matched/)).toHaveCount(0);
});

test("resource pressure interrupts recovery and blocks publication", async ({
  page,
}) => {
  const { readFile } = await import("node:fs/promises");
  const run = JSON.parse(
    await readFile("public/research/lakehouse.json", "utf8"),
  );
  const failed = {
    run_id: run.run_id,
    updated_at: run.updated_at,
    stages: run.stages.slice(0, 2),
    airflow: true,
    status: "failed",
    failed_at: "stream",
  };
  await page.route("**/demo-run.json", (route) =>
    route.fulfill({ json: failed }),
  );
  await page.goto("/");
  const preview = page.getByRole("link", { name: /Explore router recovery/ });
  await expect(preview).toContainText("Run stopped");
  await expect(preview.locator('[data-phase="failed"]')).toContainText(
    "Spark recovery",
  );
  await preview.click();
  await expect(
    page.getByRole("button", { name: /Spark recovery.*Stopped/ }),
  ).toBeVisible();
  await expect(
    page.getByRole("link", { name: "Open live history" }),
  ).toHaveCount(0);
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/experiments/");
  await page.getByRole("tab", { name: "Negative findings" }).click();
  await expect(
    page.getByRole("figure", { name: /Why Spark recovery stopped/ }),
  ).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(
    390,
  );
});

test("flow can pause, inspect recovery and open the correct run", async ({
  page,
}) => {
  const { readFile } = await import("node:fs/promises");
  const run = JSON.parse(
    await readFile("public/research/lakehouse.json", "utf8"),
  );
  await page.route("**/demo-run.json", (route) => route.fulfill({ json: run }));
  await page.goto("/operations/?flow=router");
  await expect(
    page.getByRole("link", { name: "Open live history" }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Replay flow" }).click();
  await page.getByRole("button", { name: "Pause" }).click();
  await page.getByRole("button", { name: /Spark Streaming/ }).click();
  await expect(
    page.getByText("Injected failure", { exact: true }),
  ).toBeVisible();
  await page.getByRole("button", { name: /Spark recovery/ }).click();
  await expect(page.getByText("ACK recorded", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Exit", exact: true }).click();
  await page.setViewportSize({ width: 390, height: 844 });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
  await page.getByRole("link", { name: "Open live history" }).click();
  await expect(page.locator("#asset")).toHaveValue(run.published_asset);
});
test("Trino mart selects a day and rejects a corrupted balance", async ({
  page,
}) => {
  const data = await (
    await page.request.get("/research/rpki-mart.json")
  ).json();
  data.airflow_run = "manual__2026-12-14T11:01:06+00:00";
  await page.route("**/rpki-run.json", (r) => r.fulfill({ json: data }));
  await page.goto("/rpki/");
  await expect(page.getByText("Latest verified mart")).toBeVisible();
  await expect(page.getByText(/kafka_spark_k3s/)).toBeVisible();
  await expect(page.getByText(/iceberg_trino_dbt/)).toBeVisible();
  const graph = page.getByRole("link", { name: "Open local Airflow graph" });
  await expect(graph).toHaveAttribute(
    "href",
    "http://127.0.0.1:18080/dags/rpki_history/grid?tab=graph&dag_run_id=" +
      encodeURIComponent(data.airflow_run),
  );
  await page
    .getByRole("button", { name: "September 3, 825 added, 298 removed" })
    .click();
  await expect(page.getByText("Net 527")).toBeVisible();
  await expect(
    page.getByRole("button", { name: /September 3,/ }),
  ).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByText("Sep 3 · 361,033 active")).toBeVisible();
  data.daily[2].added++;
  await page.reload();
  await expect(page.getByText(/Trino result rejected/)).toBeVisible();
});

test("report runs share the light flow and open the implementation of every step", async ({
  page,
}) => {
  const { readFile } = await import("node:fs/promises");
  await page.emulateMedia({ colorScheme: "dark", reducedMotion: "reduce" });
  await page.route("**/*-run.json", (r) => r.fulfill({ status: 503 }));
  await page.goto("/operations/");
  await page.getByRole("link", { name: "Use report run" }).click();
  const flow = page.getByRole("region", { name: "Pipeline flow" });
  await expect(flow).toHaveCSS("background-color", "rgb(255, 255, 255)");
  for (const [name, run, queries] of [
    [
      "RPKI pipeline",
      "74bfee5a4c",
      [
        "RIPE NCC",
        "Kafka",
        "Bronze",
        "Silver",
        "Gold",
        "Iceberg",
        "Trino + dbt",
        "Dashboard",
      ],
    ],
    [
      "Router recovery",
      "982af2e972",
      [
        "Kafka",
        "Spark Streaming",
        "MinIO",
        "Spark recovery",
        "Iceberg + DuckDB",
        "Trino + dbt",
        "Elasticsearch",
        "FastAPI + UI",
      ],
    ],
  ] as const) {
    await page.getByRole("link", { name, exact: true }).click();
    await expect(flow.getByText(new RegExp(run)).first()).not.toBeVisible();
    await flow.getByText("Run details").click();
    await expect(flow.getByText(new RegExp(run)).first()).toBeVisible();
    const steps = flow.getByRole("listitem");
    await expect(steps).toHaveCount(8);
    for (const [i, title] of queries.entries()) {
      const step = steps.nth(i).getByRole("button");
      await expect(step).toContainText(title);
      await step.click();
      await expect(step).toHaveAttribute("aria-pressed", "true");
      const href = await flow
        .getByRole("link", { name: /View code/ })
        .getAttribute("href");
      const [file, line] = href!.split("/blob/final/")[1].split("#L");
      const source = await readFile("../" + file, "utf-8");
      const entry = source
        .split("\n")
        [Number(line) - 1].match(/(?:def|function) (\w+)/)?.[1];
      if (file.endsWith(".sql"))
        await expect(flow).toContainText(file.split("/").at(-1)!);
      else {
        expect(entry).toBeTruthy();
        await expect(flow).toContainText(entry + "()");
      }
    }
    await flow.getByRole("button", { name: "Replay flow" }).click();
    await flow.getByRole("button", { name: "Pause" }).click();
    await expect(flow).toContainText("Step 1 of 8");
    await flow.getByRole("button", { name: "Resume" }).click();
    await flow.getByRole("button", { name: "Exit" }).click();
  }
  await page.getByRole("link", { name: "RPKI pipeline", exact: true }).click();
  await flow.getByRole("link", { name: "Open RPKI States" }).click();
  await expect(page.getByText(/Trino query/)).toContainText(
    "20261214_135720_00015_hgp88",
  );
  await page.getByRole("link", { name: "Overview", exact: true }).click();
  await expect(
    page.getByRole("link", { name: "Explore router recovery" }),
  ).toHaveAttribute("href", "/operations/?flow=router&run=report");
  await page.getByRole("link", { name: "RPKI States", exact: true }).click();
  await expect(page.getByText("Report run", { exact: true })).toBeVisible();
});

test("presentation keeps both complete flows on one laptop screen", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1366, height: 768 });
  await page.goto("/");
  await expect(page.getByRole("link", { name: /Explore/ })).toHaveCount(2);
  await expect(page.getByRole("table")).toHaveCount(0);
  await expect(page.getByRole("link", { name: "RIS Events" })).toHaveCount(0);
  await page.getByText("Data sources").click();
  await expect(page.getByText(/Verified evidence export/)).toBeVisible();
  for (const key of ["rpki", "router"]) {
    await page.goto("/operations/?flow=" + key + "&run=report");
    const flow = page.getByRole("region", { name: "Pipeline flow" });
    await expect(flow.getByRole("listitem")).toHaveCount(8);
    await expect(
      page.getByRole("button", { name: "Check API now" }),
    ).toHaveCount(0);
    await page.evaluate(() => document.fonts.ready);
    for (const step of await flow.getByRole("listitem").all()) {
      await step.getByRole("button").click();
      await expect(flow).toBeInViewport({ ratio: 1 });
    }
  }
});

test("live RPKI follows the submitted DAG and only opens its verified export", async ({
  page,
}) => {
  const data = await (
    await page.request.get("/research/rpki-mart.json")
  ).json();
  await page.route("**/rpki-run.json", (route) =>
    route.fulfill({ json: data }),
  );
  const id = "dashboard-rpki";
  let state = "";
  let submitted;
  await page.route("**/control/rpki", (route) => {
    if (route.request().method() === "POST") {
      submitted = route.request().postDataJSON();
      state = "queued";
    }
    return route.fulfill({
      json: {
        dag: "rpki_history",
        run: state ? { id, state } : null,
        progress:
          state && state !== "queued"
            ? {
                stage: "bronze",
                run_id: "1234567890",
                archives: 14,
                messages: 5085,
                read: 1000,
                interrupted: true,
              }
            : undefined,
      },
    });
  });
  await page.goto("/operations/?flow=rpki");
  await page.getByLabel("Offsets per batch").selectOption("500");
  await page.getByLabel("Replace executor").check();
  const start = page.getByRole("button", { name: "Run pipeline" });
  const result = page.getByRole("link", { name: "Open RPKI States" });
  await start.click();
  await expect(page.getByText("Queued", { exact: true })).toBeVisible();
  expect(submitted).toEqual({ limit: 500, lose_executor: true });
  await expect(start).toHaveCount(0);
  await expect(result).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Replay flow" })).toHaveCount(
    0,
  );
  state = "running";
  await expect(page.getByText(/Kafka backlog.*4,085/)).toBeVisible();
  await expect(
    page.getByRole("progressbar", { name: "Kafka offsets written to Bronze" }),
  ).toHaveAttribute("value", "1000");
  await expect(page.locator('li[data-phase="active"]')).toContainText("Bronze");
  await expect(page.getByText("Executor interrupted")).toBeVisible();
  await expect(page.getByRole("link", { name: "Airflow ↗" })).toHaveAttribute(
    "href",
    /dag_run_id=dashboard-rpki/,
  );
  state = "failed";
  await expect(page.locator('li[data-phase="failed"]')).toContainText("Bronze");
  await expect(result).toHaveCount(0);
  await expect(start).toBeEnabled();
  state = "success";
  await expect(page.getByText(/Waiting for verified export/)).toBeVisible();
  await expect(result).toHaveCount(0);
  data.airflow_run = id;
  data.run_id = "1234567890";
  await expect(result).toHaveAttribute("href", "/rpki/");
  await expect(page.getByText("14 days verified")).toBeVisible();
  await expect(page.getByText("Net -197")).toBeVisible();
});

test("router waits for the cluster and ignores a previous run's history", async ({
  page,
}) => {
  const run = await (await page.request.get("/research/lakehouse.json")).json();
  await page.route("**/demo-run.json", (route) => route.fulfill({ json: run }));
  const id = "dashboard-router";
  let blocked: string | null = "rpki_history is active";
  let state = "";
  let submitted;
  await page.route("**/control/router", (route) => {
    if (route.request().method() === "POST") {
      submitted = route.request().postDataJSON();
      state = "running";
    }
    return route.fulfill({
      json: { dag: "configstream", blocked, run: state ? { state, id } : null },
    });
  });
  await page.goto("/operations/?flow=router");
  const start = page.getByRole("button", { name: "Run pipeline" });
  const result = page.getByRole("link", { name: "Open live history" });
  await expect(start).toBeDisabled();
  blocked = null;
  await page.getByLabel("Router deliveries").selectOption("500");
  await start.click();
  await expect(page.getByText(/Preparing the K3s run/)).toBeVisible();
  expect(submitted).toEqual({ copies: 500 });
  await expect(result).toHaveCount(0);
  run.airflow_run = id;
  state = "success";
  await expect(result).toHaveAttribute(
    "href",
    "/history/?asset=" + run.published_asset,
  );
  await expect(page.getByText("v2 · timeout=20")).toBeVisible();
  await page.getByRole("link", { name: "Use report run" }).click();
  await expect(
    page.getByRole("link", { name: "Use latest run" }),
  ).toBeVisible();
  await expect(start).toHaveCount(0);
  await expect(result).toHaveCount(0);
});
