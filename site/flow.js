(() => {
  "use strict";

  // Tables 2.1 and 2.2, in the same order as Pipeline & Operations.
  // Each row supplies an icon, stage, measured result and replay caption.
  const runs = {
    router: [
      ["stream", "Kafka", "3,000 deliveries",
        "Kafka receives v1, v2 and a retry of v1 a thousand times. Each delivery gets its own offset."],
      ["spark", "Spark Streaming", "2 versions · 1 change",
        "Spark groups snapshots by device and version. The retry of v1 leaves the timeout at 20."],
      ["database", "MinIO", "Driver stopped",
        "MinIO commits the files. The test stops the Spark driver before it can acknowledge the batch."],
      ["restart", "Spark recovery", "3,000 offsets verified",
        "Spark resumes from its checkpoint and verifies the original files. The replay still yields one change."],
      ["table", "Iceberg + DuckDB", "2 files → 1 file",
        "DuckDB checks the offsets. Iceberg combines the two files and keeps both snapshot versions."],
      ["shield", "Trino + dbt", "9 tests passed",
        "Trino reads the Iceberg tables. The dbt tests confirm that the change links adjacent versions."],
      ["search", "Elasticsearch", "3 records indexed",
        "Elasticsearch indexes two snapshots and one change. Reusing their IDs keeps retries from adding records."],
      ["screen", "FastAPI + UI", "Timeout 10 → 20",
        "The dashboard retrieves the device history through FastAPI. The snapshot and change IDs match Trino."],
    ],
    rpki: [
      ["globe", "RIPE NCC", "14 archives",
        "Replay verified on 14 Dec 2026. The source window contains RIPE NCC archives dated 1–14 Sep 2026."],
      ["stream", "Kafka", "5,085 deliveries",
        "The producer sends 5,071 chunks and repeats the first chunk of each day, adding 14 retries."],
      ["database", "Bronze", "5,085 offsets",
        "Spark writes every delivery to Parquet in six batches, preserving its Kafka offset."],
      ["spark", "Silver", "5,062,923 observations",
        "Spark checks each chunk, removes repeats and expands the remaining chunks into daily observations."],
      ["layers", "Gold", "367,204 authorizations",
        "Spark records the days each routing authorization appeared using one bit per day."],
      ["table", "Iceberg", "3 tables",
        "Airflow passes the run ID to the next task. PyIceberg registers the three layers in place."],
      ["shield", "Trino + dbt", "5 tests passed",
        "Trino compares consecutive days. All 14 daily totals match an independent SQLite calculation."],
      ["screen", "Dashboard", "14 days verified",
        "On day 14, the dashboard shows 256 additions and 453 removals. The active total fell by 197."],
    ],
  };

  const flow = document.querySelector("#flow");
  const map = flow.querySelector("#pipeline");
  const tabs = flow.querySelectorAll("[data-flow]");
  const toggle = flow.querySelector("#play-flow");
  const motion = matchMedia("(prefers-reduced-motion: reduce)");
  let key = "router";
  let current = 0;
  let playing = !motion.matches;
  let visible = false;
  let timer;

  function schedule() {
    clearTimeout(timer);
    const running = playing && visible && !document.hidden;
    map.classList.toggle("running", running);
    if (running) {
      timer = setTimeout(() => {
        current = (current + 1) % runs[key].length;
        paint();
      }, 3200);
    }
  }

  function paint() {
    const stages = runs[key];
    Array.from(map.children).forEach((item, i) => {
      item.dataset.phase = i === current ? "active" : i < current ? "done" : "waiting";
      item.querySelector("button").setAttribute("aria-pressed", i === current);
    });
    flow.querySelector("#step-count").textContent = `0${current + 1} / 0${stages.length}`;
    flow.querySelector("#step-detail").textContent = stages[current][3];
    toggle.title = playing ? "Pause animation" : "Play animation";
    toggle.setAttribute("aria-label", toggle.title);
    toggle.querySelector("use").setAttribute("href", playing ? "#pause" : "#play");
    schedule();
  }

  function showRun(name) {
    key = name;
    current = 0;
    tabs.forEach((tab) => tab.setAttribute("aria-pressed", tab.dataset.flow === key));
    map.replaceChildren(...runs[key].map(([icon, title, result, detail], i) => {
      const item = document.createElement("li");
      if (key === "router" && i === 2) item.className = "interruption";
      item.innerHTML = `
        <button aria-description="${detail}">
          <svg aria-hidden="true"><use href="#${icon}"/></svg>
          <span class="step-number">0${i + 1}</span>
          <strong>${title}</strong>
          <span class="metric">${result}</span>
        </button>
        <span class="wire" aria-hidden="true"></span>`;
      item.querySelector("button").addEventListener("click", () => {
        playing = false;
        current = i;
        paint();
      });
      return item;
    }));
    paint();
  }

  tabs.forEach((tab) => tab.addEventListener("click", () => {
    if (key !== tab.dataset.flow) showRun(tab.dataset.flow);
  }));
  toggle.addEventListener("click", () => {
    playing = !playing;
    paint();
  });
  flow.querySelector("#reset-flow").addEventListener("click", () => {
    current = 0;
    playing = true;
    paint();
  });
  motion.addEventListener("change", () => {
    playing = false;
    paint();
  });
  document.addEventListener("visibilitychange", schedule);
  showRun(key);
  flow.hidden = false;
  if ("IntersectionObserver" in window) {
    new IntersectionObserver(([entry]) => {
      visible = entry.isIntersecting;
      schedule();
    }, { threshold: 0.25 }).observe(map);
  } else {
    visible = true;
    schedule();
  }
})();
