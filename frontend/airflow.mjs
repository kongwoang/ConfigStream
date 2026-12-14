// Only loaded by the loopback gateway started with --live.
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const root = fileURLToPath(new URL("../", import.meta.url));
const home = root + ".cache/airflow";
const dags = { rpki: "rpki_history", router: "configstream" };
let submitting = false;

export function parameters(flow, body) {
  if (!body || typeof body !== "object" || Array.isArray(body)) return;
  if (
    flow === "rpki" &&
    Object.keys(body).length === 2 &&
    [500, 1000, 2000].includes(body.limit) &&
    typeof body.lose_executor === "boolean"
  )
    return { limit: body.limit, lose_executor: body.lose_executor };
  if (
    flow === "router" &&
    Object.keys(body).length === 1 &&
    [100, 500, 1000].includes(body.copies)
  )
    return { copies: body.copies };
}

function inspect(dag) {
  const db = new DatabaseSync(home + "/airflow.db", { readOnly: true });
  try {
    const get = (sql, ...args) => db.prepare(sql).get(...args);
    const scheduler =
      get(`SELECT 1 FROM job WHERE job_type='SchedulerJob' AND state='running'
      AND latest_heartbeat > datetime('now','-30 seconds')`);
    const enabled = get(
      "SELECT 1 FROM dag WHERE dag_id=? AND is_paused=0 AND is_active=1",
      dag,
    );
    const active = get(
      "SELECT dag_id FROM dag_run WHERE state IN ('queued','running') LIMIT 1",
    );
    const run = get(
      `SELECT run_id AS id,state,start_date, end_date FROM dag_run
      WHERE dag_id=? ORDER BY dag_run.id DESC LIMIT 1`,
      dag,
    );
    const task =
      run &&
      get(
        `SELECT task_id, state FROM task_instance WHERE dag_id=? AND run_id=?
      AND state in ('running','up_for_retry','failed','queued') ORDER BY start_date DESC LIMIT 1`,
        dag,
        run.id,
      );
    const blocked = submitting
      ? "Submitting to Airflow"
      : active
        ? active.dag_id + " is active"
        : !scheduler
          ? "Start the Airflow scheduler"
          : !enabled
            ? "Enable " + dag + " in Airflow"
            : null;
    return { dag, blocked, run: run ?? null, task: task ?? null };
  } finally {
    db.close();
  }
}

async function trigger(dag, conf) {
  const id = "dashboard-" + randomUUID();
  await promisify(execFile)(
    root + ".tools/airflow/bin/airflow",
    ["dags", "trigger", dag, "--run-id", id, "--conf", JSON.stringify(conf)],
    {
      cwd: root,
      timeout: 30000,
      env: {
        ...process.env,
        AIRFLOW_HOME: home,
        AIRFLOW__CORE__LOAD_EXAMPLES: "False",
        AIRFLOW__CORE__DAGS_FOLDER: root + "infra/airflow/dags",
      },
    },
  );
}

export async function control(request, response, flow) {
  const send = (code, body) =>
    response
      .writeHead(code, {
        "Content-Type": "application/json",
        "Cache-Control": "no-store",
      })
      .end(JSON.stringify(body));
  const { host, origin } = request.headers;
  if (
    !["127.0.0.1:13000", "localhost:13000"].includes(host) ||
    (origin && origin !== "http://" + host)
  )
    return send(403, { error: "Local dashboard only" });
  const dag = dags[flow];
  if (request.method === "POST") {
    if (
      !origin ||
      request.headers["x-configstream"] !== "run" ||
      request.headers["content-type"] !== "application/json"
    )
      return send(403, { error: "Use the local dashboard" });
    let payload = "";
    for await (const chunk of request) {
      payload += chunk;
      if (payload.length > 256)
        return send(413, { error: "Request too large" });
    }
    let conf;
    try {
      conf = parameters(flow, JSON.parse(payload));
    } catch {
      /* invalid JSON */
    }
    if (!conf) return send(400, { error: "Invalid run settings" });
    const { blocked } = inspect(dag);
    if (blocked) return send(409, { error: blocked });
    submitting = true;
    try {
      await trigger(dag, conf);
    } catch {
      return send(503, { error: "Check the Airflow graph before retrying." });
    } finally {
      submitting = false;
    }
  } else if (request.method !== "GET")
    return send(405, { error: "Unsupported method" });
  const state = inspect(dag);
  if (flow === "rpki" && state.run) {
    const file = root + ".cache/phase20-k8s-closure/rpki-live.json";
    const progress = JSON.parse(
      await readFile(file, "utf8").catch(() => "null"),
    );
    if (progress?.airflow_run === state.run.id) state.progress = progress;
  }
  send(request.method === "POST" ? 202 : 200, state);
}
