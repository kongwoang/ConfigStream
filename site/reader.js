(() => {
  "use strict";

  // Each outline follows its own contents page. PDF page numbers include front matter.
  const docs = {
    slide: {
      title: "Slides", count: 30, lastSectionPage: 29,
      chapters: [
        { title: "Introduction", start: 3 },
        { title: "Architecture & Design", start: 6 },
        { title: "Implementation Details", start: 13 },
        { title: "Experiments", start: 20 },
        { title: "Conclusion", start: 26 },
        { title: "Key Takeaways", start: 28 },
      ],
    },
    report: {
      title: "Report", count: 41, lastSectionPage: 35,
      chapters: [
        { title: "Problem Definition", start: 4 },
        { title: "Architecture and Design", start: 11 },
        { title: "Implementation Details", start: 16 },
        { title: "Lessons Learned", start: 30 },
      ],
    },
  };
  const viewer = document.querySelector("#documents");
  const stage = viewer.querySelector(".stage");
  const pages = viewer.querySelector("#pages");
  const input = viewer.querySelector("#page");
  const prev = viewer.querySelector("#prev-page");
  const next = viewer.querySelector("#next-page");
  const pageLink = viewer.querySelector("#pdf-page");
  const save = viewer.querySelector("#save");
  const outline = viewer.querySelector("#chapters");
  const picker = viewer.querySelector("#chapter-picker");
  const expand = viewer.querySelector("#fullscreen");
  const zoomOut = viewer.querySelector("#zoom-out");
  const zoomReset = viewer.querySelector("#zoom-reset");
  const zoomIn = viewer.querySelector("#zoom-in");
  const reduced = matchMedia("(prefers-reduced-motion: reduce)");
  const clamp = (n, min, max) => Math.max(min, Math.min(max, n));
  const twoDigits = (n) => String(n).padStart(2, "0");
  let key;
  let page;
  let zoom = 100;
  let drag;
  let stride;
  let offset;
  let measuredHeight;

  function syncPage() {
    // Rotation can clamp scrollTop before ResizeObserver measures the new paper.
    // Keep the last position in page units until the layout is ready.
    if (stage.scrollHeight !== measuredHeight) return;
    const doc = docs[key];
    doc.position = (stage.scrollTop + offset) / stride;
    const number = clamp(Math.round(doc.position) + 1, 1, doc.count);
    if (page === number) return;
    page = number;
    input.value = page;
    prev.disabled = page === 1;
    next.disabled = page === docs[key].count;
    pageLink.href = `${key}.pdf#page=${page}`;
    pageLink.title = `Open page ${page} in PDF`;
    pageLink.setAttribute("aria-label", pageLink.title);
    viewer.querySelector("#page-status").textContent = `${docs[key].title}, page ${page} of ${docs[key].count}`;

    // Keep the cover, closing slide and back matter outside the sections.
    picker.value = "";
    doc.chapters.forEach(({ start }, i) => {
      const end = doc.chapters[i + 1]?.start ?? doc.lastSectionPage + 1;
      const active = start <= page && page < end;
      outline.children[i].firstElementChild.setAttribute("aria-current", active);
      if (active) picker.value = start;
    });
  }

  function measure() {
    const first = pages.children[0].getBoundingClientRect();
    stride = pages.children[1].getBoundingClientRect().top - first.top;
    offset = (stage.clientHeight - first.height) / 2 - parseFloat(getComputedStyle(pages).paddingTop);
    measuredHeight = stage.scrollHeight;
    stage.scrollTop = (docs[key].position ?? -0.5) * stride - offset;
    syncPage();
  }

  function goTo(number) {
    const target = clamp(number, 1, docs[key].count);
    input.value = page;
    stage.scrollTo({
      top: (target - 1) * stride,
      left: 0,
      behavior: !reduced.matches && Math.abs(target - page) === 1 ? "smooth" : "instant",
    });
    syncPage();
  }

  // Reserve each sheet's size upfront so unloaded images never move the scrollbar.
  function loadSheet(sheet) {
    const number = sheet.dataset.page;
    const image = new Image();
    image.alt = `${docs[key].title}, page ${number}`;
    image.decoding = "async";
    image.draggable = false;
    const href = `${key}.pdf#page=${number}`;
    image.onerror = () => {
      const link = document.createElement("a");
      link.href = href;
      link.textContent = `Open page ${number} in PDF ↗`;
      sheet.replaceChildren(link);
    };
    image.src = `preview/${key}-${twoDigits(number)}.jpg`;
    sheet.append(image);
  }

  const nearby = "IntersectionObserver" in window && new IntersectionObserver((entries) => {
    for (const { target, isIntersecting } of entries) {
      if (!isIntersecting || !target.isConnected) continue;
      nearby.unobserve(target);
      loadSheet(target);
    }
  }, { root: stage, rootMargin: "720px 0px" });

  function setZoom(value) {
    zoom = clamp(value, 75, 225);
    zoomIn.disabled = zoom === 225;
    zoomOut.disabled = zoom === 75;
    zoomReset.textContent = zoom + "%";
    pages.style.setProperty("--zoom", zoom / 100);
    measure();
    stage.scrollLeft = (stage.scrollWidth - stage.clientWidth) / 2;
    stage.classList.toggle("pan", stage.scrollWidth > stage.clientWidth);
  }

  function showDocument(name) {
    if (name === key) return;
    key = name;
    page = null;
    viewer.dataset.doc = key;
    const doc = docs[key];
    viewer.querySelector("#slides-tab").setAttribute("aria-pressed", key === "slide");
    viewer.querySelector("#report-tab").setAttribute("aria-pressed", key === "report");
    viewer.querySelector("#count").textContent = doc.count;
    save.href = key + ".pdf";
    save.download = `ConfigStream-${doc.title}.pdf`;
    save.title = "Download " + doc.title.toLowerCase();
    save.setAttribute("aria-label", save.title);

    picker.replaceChildren(new Option("Jump to section", ""));
    picker.options[0].disabled = true;
    outline.replaceChildren(...doc.chapters.map(({ title, start }, i) => {
      const item = document.createElement("li");
      const button = document.createElement("button");
      const number = document.createElement("span");
      const label = document.createElement("small");
      number.textContent = twoDigits(i + 1);
      label.textContent = `p. ${start}`;
      button.append(number, title, label);
      button.addEventListener("click", () => goTo(start));
      item.append(button);
      picker.add(new Option(`${number.textContent}  ${title} · ${label.textContent}`, start));
      return item;
    }));

    if (nearby) nearby.disconnect();
    pages.replaceChildren(...Array.from({ length: doc.count }, (_, i) => {
      const sheet = document.createElement("div");
      sheet.className = "sheet";
      sheet.dataset.page = i + 1;
      if (nearby) nearby.observe(sheet);
      else loadSheet(sheet);
      return sheet;
    }));
    setZoom(100);
  }

  function setExpanded(value) {
    document.body.classList.toggle("expanded", value);
    viewer.classList.toggle("expanded", value);
    for (const el of document.querySelectorAll("header, #flow, #results, footer")) el.inert = value;
    expand.title = value ? "Close expanded viewer (Esc)" : "Expand viewer";
    expand.setAttribute("aria-label", expand.title);
    expand.querySelector("use").setAttribute("href", value ? "#collapse" : "#expand");
    setZoom(zoom);
    expand.focus({ preventScroll: true });
    if (!value) viewer.scrollIntoView({ block: "nearest", behavior: "instant" });
  }

  // Touch uses native inertial scrolling. Mouse and pen can grab the paper.
  stage.addEventListener("pointerdown", (event) => {
    if (!event.isPrimary || event.button !== 0 || event.target.closest("a")) return;
    if (event.clientX >= stage.getBoundingClientRect().left + stage.clientWidth) return;
    drag = {
      id: event.pointerId, x: event.clientX, y: event.clientY,
      top: stage.scrollTop, left: stage.scrollLeft, page,
    };
    stage.setPointerCapture(event.pointerId);
    if (event.pointerType !== "touch") stage.classList.add("dragging");
  });
  stage.addEventListener("pointermove", (event) => {
    if (event.pointerId !== drag?.id || event.pointerType === "touch") return;
    stage.scrollTop = drag.top + drag.y - event.clientY;
    stage.scrollLeft = drag.left + drag.x - event.clientX;
  });
  stage.addEventListener("pointerup", (event) => {
    if (event.pointerId !== drag?.id || stage.classList.contains("pan")) return;
    const dx = drag.x - event.clientX;
    const dy = drag.y - event.clientY;
    if (Math.abs(dx) > 45 && Math.abs(dx) > Math.abs(dy) * 1.5) {
      goTo(drag.page + Math.sign(dx));
    }
  });
  stage.addEventListener("lostpointercapture", (event) => {
    if (event.pointerId !== drag?.id) return;
    drag = null;
    stage.classList.remove("dragging");
  });

  stage.addEventListener("scroll", syncPage, { passive: true });
  viewer.querySelector("#slides-tab").onclick = () => showDocument("slide");
  viewer.querySelector("#report-tab").onclick = () => showDocument("report");
  picker.onchange = () => goTo(Number(picker.value));
  prev.onclick = () => goTo(page - 1);
  next.onclick = () => goTo(page + 1);
  zoomOut.onclick = () => setZoom(zoom - 25);
  zoomIn.onclick = () => setZoom(zoom + 25);
  zoomReset.onclick = () => setZoom(100);
  expand.onclick = () => setExpanded(!viewer.classList.contains("expanded"));
  input.onfocus = () => input.select();
  input.onchange = () => {
    if (/^\d+$/.test(input.value)) goTo(Number(input.value));
    else input.value = page;
  };
  input.onkeydown = (event) => {
    if (event.key === "Enter") stage.focus({ preventScroll: true });
  };

  // Leave ordinary page scrolling and form controls to the browser.
  viewer.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && viewer.classList.contains("expanded")) {
      setExpanded(false);
      return;
    }
    if (event.target.matches("input, select") || event.metaKey || event.ctrlKey || event.altKey) return;
    const targets = { ArrowLeft: page - 1, ArrowRight: page + 1, Home: 1, End: docs[key].count };
    if (Object.hasOwn(targets, event.key)) {
      event.preventDefault();
      goTo(targets[event.key]);
    }
  });

  showDocument("slide");
  new ResizeObserver(() => setZoom(zoom)).observe(stage);
  // Keep real PDF links for new tabs and browsers without JavaScript.
  for (const link of document.querySelectorAll(".actions a, .flow-caption a, .result-card a")) {
    link.addEventListener("click", (event) => {
      if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
      event.preventDefault();
      showDocument(link.pathname.endsWith("/slide.pdf") ? "slide" : "report");
      const number = new URLSearchParams(link.hash.slice(1)).get("page");
      if (number) goTo(Number(number));
      viewer.scrollIntoView();
      stage.focus({ preventScroll: true });
    });
  }

  const progress = document.querySelector("#scroll-progress");
  function updateProgress() {
    const distance = document.documentElement.scrollHeight - window.innerHeight;
    progress.style.transform = `scaleX(${distance > 0 ? window.scrollY / distance : 0})`;
  }
  window.addEventListener("scroll", updateProgress, { passive: true });
  window.addEventListener("resize", updateProgress);
  window.addEventListener("load", updateProgress);
  if ("IntersectionObserver" in window) {
    const observer = new IntersectionObserver((entries) => {
      for (const entry of entries) {
        if (entry.isIntersecting) {
          entry.target.classList.add("is-visible");
          observer.unobserve(entry.target);
        }
      }
    });
    document.querySelectorAll(".reveal").forEach((section) => observer.observe(section));
  }
  const hero = document.querySelector(".hero");
  if (matchMedia("(pointer: fine)").matches) {
    hero.addEventListener("pointermove", (event) => {
      if (reduced.matches) return;
      const box = hero.getBoundingClientRect();
      hero.style.setProperty("--pointer-x", (event.clientX - box.left) / box.width - .5);
      hero.style.setProperty("--pointer-y", (event.clientY - box.top) / box.height - .5);
    });
    hero.addEventListener("pointerleave", () => {
      hero.style.removeProperty("--pointer-x");
      hero.style.removeProperty("--pointer-y");
    });
  }
})();
