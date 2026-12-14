import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { resolve, extname } from "node:path";
import { fileURLToPath } from "node:url";

const live = process.argv.includes("--live")
  ? await import("../airflow.mjs")
  : null;
const root = fileURLToPath(new URL("../out/", import.meta.url));
const types = {
  ".html": "text/html",
  ".json": "application/json",
  ".js": "text/javascript",
  ".css": "text/css",
  ".woff2": "font/woff2",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".ico": "image/x-icon",
};
createServer(async (request, response) => {
  try {
    const url = new URL(request.url, "http://127.0.0.1");
    const match = /^\/control\/(rpki|router)$/.exec(url.pathname);
    if (match && live) return await live.control(request, response, match[1]);
    if (match && request.method === "GET") {
      response
        .writeHead(200, {
          "Content-Type": "application/json",
          "Cache-Control": "no-store",
        })
        .end("null");
      return;
    }
    if (!["GET", "HEAD"].includes(request.method)) {
      response.writeHead(405, { Allow: "GET, HEAD" }).end();
      return;
    }
    if (
      ["/demo-run.json", "/rpki-run.json", "/metrics"].includes(url.pathname)
    ) {
      const path = new URL(
        url.pathname === "/rpki-run.json"
          ? "../../.cache/phase20-k8s-closure/rpki-run.json"
          : "../../.cache/phase20-k8s-closure/demo-run.json",
        import.meta.url,
      );
      const data = await readFile(path).catch(() => "null");
      if (url.pathname === "/metrics") {
        const run = JSON.parse(data);
        const [kafka, fault, replay, batch] = run?.stages ?? [];
        const load = async (name) =>
          JSON.parse(await readFile(new URL(name, path)).catch(() => "null"));
        const mart = await load("rpki-run.json");
        const progress = await load("rpki-progress.json");
        const gauges = {
          rpki_pending:
            progress && Date.now() / 1000 - progress.timestamp < 30
              ? progress.pending
              : null,
          rpki_silver_rows: mart?.silver,
          rpki_gold_members: mart?.gold,
          rpki_mart_days: mart?.daily?.length,
          rpki_spark_seconds: mart?.spark_seconds,
          rpki_verified_seconds: Date.parse(mart?.verified_at) / 1000,
          deliveries: kafka?.acknowledged,
          distinct_offsets: batch?.offsets,
          versions: batch?.snapshots,
          changes: batch?.adjacent_diffs,
          dbt_tests_passed: run?.quality?.tests_passed,
          recovery_seconds: replay?.seconds,
          fault_seconds: fault?.seconds,
          verified: Number(
            run?.status === "verified" && !!run?.published_asset,
          ),
          failed: Number(run?.status === "failed"),
          updated_seconds: Date.parse(run?.updated_at) / 1000,
        };
        const body = Object.entries(gauges)
          .filter(([, value]) => Number.isFinite(value))
          .map(
            ([key, value]) => `# TYPE configstream_${key} gauge
configstream_${key} ${value}
`,
          )
          .join("");
        response
          .writeHead(200, {
            "Content-Type": "text/plain; version=0.0.4",
            "Cache-Control": "no-store",
          })
          .end(body);
        return;
      }
      response
        .writeHead(200, {
          "Content-Type": "application/json",
          "Cache-Control": "no-store",
        })
        .end(request.method === "HEAD" ? undefined : data);
      return;
    }
    if (
      /^\/api\/v1\/(snapshots|diffs|alerts|assets)(\/|$)/.test(url.pathname) ||
      ["/healthz", "/readyz"].includes(url.pathname)
    ) {
      const upstream = await fetch(
        `http://127.0.0.1:18800${url.pathname}${url.search}`,
        { signal: AbortSignal.timeout(10000) },
      );
      response
        .writeHead(upstream.status, {
          "Content-Type": "application/json",
          "Cache-Control": "no-store",
        })
        .end(
          request.method === "HEAD"
            ? undefined
            : Buffer.from(await upstream.arrayBuffer()),
        );
      return;
    }
    const path = resolve(
      root,
      "." +
        decodeURIComponent(url.pathname) +
        (url.pathname.endsWith("/") ? "index.html" : ""),
    );
    if (!path.startsWith(root)) {
      response.writeHead(404).end();
      return;
    }
    const data = await readFile(path);
    response
      .writeHead(200, {
        "Content-Type": types[extname(path)] ?? "application/octet-stream",
        "Content-Length": data.length,
      })
      .end(request.method === "HEAD" ? undefined : data);
  } catch {
    response
      .writeHead(503, { "Content-Type": "application/json" })
      .end(
        request.method === "HEAD"
          ? undefined
          : JSON.stringify({ error: "Unavailable" }),
      );
  }
}).listen(13000, "127.0.0.1", () =>
  console.log("Static dashboard ready on 127.0.0.1:13000"),
);
