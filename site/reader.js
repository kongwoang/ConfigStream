(() => {
  "use strict";

  // Each outline follows its own contents page. PDF page numbers include front matter.
  const docs = {
    slide: {
      title: "Slides", file: "slide.pdf?v=12", count: 33, lastSectionPage: 32,
      help: "Use the arrows to change slides. In fullscreen, click a slide to advance.",
      current: 1,
      chapters: [
        { title: "Introduction", start: 3 },
        { title: "Architecture & Design", start: 7 },
        { title: "Implementation Details", start: 16 },
        { title: "Experiments", start: 23 },
        { title: "Conclusion", start: 29 },
        { title: "Key Takeaways", start: 31 },
      ],
    },
    report: {
      title: "Report", file: "report.pdf?v=7", count: 43, lastSectionPage: 37,
      help: "Scroll or drag to read. Swipe to turn pages. Use + to zoom in fullscreen.",
      chapters: [
        { title: "Problem Definition", start: 5 },
        { title: "Architecture and Design", start: 12 },
        { title: "Implementation Details", start: 17 },
        { title: "Lessons Learned", start: 32 },
      ],
    },
  };
  const viewer = document.querySelector("#documents");
  const stage = viewer.querySelector(".stage");
  const pages = viewer.querySelector("#pages");
  const input = viewer.querySelector("#page");
  const field = viewer.querySelector(".page-field");
  const prev = viewer.querySelector("#prev-page");
  const next = viewer.querySelector("#next-page");
  const pageLink = viewer.querySelector("#pdf-page");
  const save = viewer.querySelector("#save");
  const outline = viewer.querySelector("#chapters");
  const picker = viewer.querySelector("#chapter-picker");
  const expand = viewer.querySelector("#fullscreen");
  const toolbar = viewer.querySelector(".tools");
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
  let hideTimer;

  function placeArrows() {
    const inline = key === "slide" && !viewer.classList.contains("expanded");
    const center = inline ? pages : field;
    center.before(prev);
    center.after(next);
  }

  function syncReport() {
    // Rotation can clamp scrollTop before ResizeObserver measures the new paper.
    // Keep the last position in page units until the layout is ready.
    if (key !== "report" || stage.scrollHeight !== measuredHeight) return;
    const doc = docs.report;
    doc.position = (stage.scrollTop + offset) / stride;
    updatePage(clamp(Math.round(doc.position) + 1, 1, doc.count));
  }

  function updatePage(number) {
    if (page === number) return;
    const doc = docs[key];
    page = number;
    input.value = page;
    const focused = document.activeElement;
    prev.disabled = page === 1;
    next.disabled = page === doc.count;
    // Keep keyboard navigation active when the last press disables its button.
    if ((focused === prev || focused === next) && focused.disabled) stage.focus({ preventScroll: true });
    pageLink.href = `${doc.file}#page=${page}`;
    pageLink.title = `Open page ${page} in PDF`;
    pageLink.setAttribute("aria-label", pageLink.title);
    viewer.querySelector("#page-status").textContent = `${doc.title}, page ${page} of ${doc.count}`;

    // Keep the cover, closing slide and back matter outside the sections.
    picker.value = "";
    doc.chapters.forEach(({ start }, i) => {
      const end = doc.chapters[i + 1]?.start ?? doc.lastSectionPage + 1;
      const active = start <= page && page < end;
      outline.children[i].firstElementChild.setAttribute("aria-current", active);
      if (active) picker.value = start;
    });
  }

  function measureReport() {
    const first = pages.children[0].getBoundingClientRect();
    stride = pages.children[1].getBoundingClientRect().top - first.top;
    offset = (stage.clientHeight - first.height) / 2 - parseFloat(getComputedStyle(pages).paddingTop);
    measuredHeight = stage.scrollHeight;
    stage.scrollTop = (docs.report.position ?? -0.5) * stride - offset;
    syncReport();
  }

  function goTo(number) {
    const target = clamp(number, 1, docs[key].count);
    input.value = page;
    if (key === "slide") return showSlide(target);
    stage.scrollTo({
      top: (target - 1) * stride,
      left: (stage.scrollWidth - stage.clientWidth) / 2,
      behavior: !reduced.matches && Math.abs(target - page) === 1 ? "smooth" : "instant",
    });
    syncReport();
  }

  function showSlide(number) {
    if (number === page) return;
    docs.slide.current = number;
    const sheet = makeSheet(number);
    loadSheet(sheet);
    pages.replaceChildren(sheet);
    updatePage(number);
    centerSlide();

    // Preload the next slide without adding it to the scroll area.
    if (number < docs.slide.count) {
      const preview = new Image();
      preview.fetchPriority = "low";
      preview.src = previewUrl(number + 1);
    }
  }

  function centerSlide() {
    stage.scrollTop = (stage.scrollHeight - stage.clientHeight) / 2;
    stage.scrollLeft = (stage.scrollWidth - stage.clientWidth) / 2;
  }

  function makeSheet(number) {
    const sheet = document.createElement("div");
    sheet.className = "sheet";
    sheet.dataset.page = number;
    return sheet;
  }

  function previewUrl(number) {
    return `preview/${key}-${twoDigits(number)}.jpg?v=${key === "slide" ? 12 : 8}`;
  }

  function loadSheet(sheet) {
    const number = sheet.dataset.page;
    const image = new Image();
    image.alt = `${docs[key].title}, page ${number}`;
    image.decoding = "async";
    image.draggable = false;
    const href = `${docs[key].file}#page=${number}`;
    image.onerror = () => {
      const link = document.createElement("a");
      link.href = href;
      link.textContent = `Open page ${number} in PDF ↗`;
      sheet.replaceChildren(link);
    };
    image.src = previewUrl(number);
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
    stage.classList.toggle("fitted", zoom <= 100);
    zoomIn.disabled = zoom === 225;
    zoomOut.disabled = zoom === 75;
    zoomReset.textContent = zoom + "%";
    pages.style.setProperty("--zoom", zoom / 100);
    if (key === "slide") centerSlide();
    else {
      measureReport();
      stage.scrollLeft = (stage.scrollWidth - stage.clientWidth) / 2;
    }
    stage.classList.toggle("pan", stage.scrollWidth > stage.clientWidth ||
      (key === "slide" && stage.scrollHeight > stage.clientHeight));
  }

  function showDocument(name) {
    if (name === key) return;
    key = name;
    page = null;
    viewer.dataset.doc = key;
    const doc = docs[key];
    viewer.querySelector("#reader-help").textContent = doc.help;
    placeArrows();
    viewer.querySelector("#slides-tab").setAttribute("aria-pressed", key === "slide");
    viewer.querySelector("#report-tab").setAttribute("aria-pressed", key === "report");
    viewer.querySelector("#count").textContent = doc.count;
    save.href = doc.file;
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
    if (key === "slide") showSlide(doc.current);
    else {
      // Reserve every report page so loading previews never shifts the scrollbar.
      pages.replaceChildren(...Array.from({ length: doc.count }, (_, i) => {
        const sheet = makeSheet(i + 1);
        if (nearby) nearby.observe(sheet);
        else loadSheet(sheet);
        return sheet;
      }));
    }
    setZoom(100);
  }

  function showControls() {
    clearTimeout(hideTimer);
    if (!viewer.classList.contains("expanded")) return;
    viewer.classList.remove("idle");
    hideTimer = setTimeout(() => {
      if (toolbar.querySelector(":focus-visible") || (matchMedia("(hover: hover)").matches && toolbar.matches(":hover"))) return;
      viewer.classList.add("idle");
    }, 2300);
  }

  function setExpanded(value, scale = 100) {
    const current = page;
    const atPageStart = key === "report" && Math.abs(stage.scrollTop - (current - 1) * stride) < 2;
    document.body.classList.toggle("expanded", value);
    viewer.classList.toggle("expanded", value);
    placeArrows();
    viewer.classList.remove("idle");
    for (const el of document.querySelectorAll("header, #flow, #results, footer")) el.inert = value;
    expand.title = value ? "Exit fullscreen (Esc)" : "Enter fullscreen (F)";
    expand.setAttribute("aria-label", expand.title);
    expand.querySelector("use").setAttribute("href", value ? "#collapse" : "#expand");
    zoomIn.title = value ? "Zoom in" : "Zoom in and enter fullscreen";
    setZoom(scale);
    if (atPageStart) goTo(current);
    (value ? stage : expand).focus({ preventScroll: true });
    showControls();
    if (!value) viewer.scrollIntoView({ block: "nearest", behavior: "instant" });
  }

  const fullscreenElement = () => document.fullscreenElement || document.webkitFullscreenElement;

  async function enterFullscreen(scale = 100) {
    setExpanded(true, scale);
    // Keep the viewport-sized layout if the browser only supports fullscreen video.
    try {
      if (viewer.requestFullscreen) await viewer.requestFullscreen({ navigationUI: "hide" });
      else viewer.webkitRequestFullscreen?.();
    } catch {
      // Embedded browsers may deny the request. The exit control still works.
    }
  }

  async function exitFullscreen() {
    if (fullscreenElement() !== viewer) return setExpanded(false);
    if (document.exitFullscreen) await document.exitFullscreen();
    else document.webkitExitFullscreen();
  }

  function fullscreenChanged() {
    // Escape and browser controls can exit without a key event reaching the page.
    if (fullscreenElement() !== viewer && viewer.classList.contains("expanded")) setExpanded(false);
  }
  document.addEventListener("fullscreenchange", fullscreenChanged);
  document.addEventListener("webkitfullscreenchange", fullscreenChanged);
  viewer.addEventListener("pointermove", showControls);
  viewer.addEventListener("pointerdown", showControls);
  viewer.addEventListener("focusin", showControls);

  // Inline slides use the side arrows. In fullscreen, distinguish a tap from a pan.
  stage.addEventListener("pointerdown", (event) => {
    if (!event.isPrimary || event.button !== 0 || event.target.closest("a, button")) return;
    if (key === "slide" && !viewer.classList.contains("expanded")) return;
    if (event.clientX >= stage.getBoundingClientRect().left + stage.clientWidth) return;
    drag = {
      id: event.pointerId, x: event.clientX, y: event.clientY,
      top: stage.scrollTop, left: stage.scrollLeft, page,
      advance: key === "slide" && !!event.target.closest(".sheet"),
    };
    stage.setPointerCapture(event.pointerId);
    if (event.pointerType !== "touch" && (key === "report" || zoom > 100)) stage.classList.add("dragging");
  });
  stage.addEventListener("pointermove", (event) => {
    if (event.pointerId !== drag?.id) return;
    if (Math.hypot(drag.x - event.clientX, drag.y - event.clientY) > 6) drag.advance = false;
    if (!stage.classList.contains("dragging")) return;
    stage.scrollTop = drag.top + drag.y - event.clientY;
    stage.scrollLeft = drag.left + drag.x - event.clientX;
  });
  stage.addEventListener("pointerup", (event) => {
    if (event.pointerId !== drag?.id) return;
    const dx = drag.x - event.clientX;
    const dy = drag.y - event.clientY;
    if (key === "slide") {
      if (drag.advance && Math.hypot(dx, dy) <= 6 && viewer.classList.contains("expanded")) goTo(page + 1);
    } else if (!stage.classList.contains("pan") && Math.abs(dx) > 45 && Math.abs(dx) > Math.abs(dy) * 1.5) {
      goTo(drag.page + Math.sign(dx));
    }
  });
  stage.addEventListener("lostpointercapture", (event) => {
    if (event.pointerId !== drag?.id) return;
    drag = null;
    stage.classList.remove("dragging");
  });

  stage.addEventListener("scroll", syncReport, { passive: true });
  viewer.querySelector("#slides-tab").onclick = () => showDocument("slide");
  viewer.querySelector("#report-tab").onclick = () => showDocument("report");
  picker.onchange = () => goTo(Number(picker.value));
  prev.onclick = () => goTo(page - 1);
  next.onclick = () => goTo(page + 1);
  zoomOut.onclick = () => setZoom(zoom - 25);
  zoomIn.onclick = () => {
    if (!viewer.classList.contains("expanded") && zoom >= 100) enterFullscreen(zoom + 25);
    else setZoom(zoom + 25);
  };
  zoomReset.onclick = () => setZoom(100);
  expand.onclick = () => viewer.classList.contains("expanded") ? exitFullscreen() : enterFullscreen();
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
      exitFullscreen();
      return;
    }
    if (event.target.matches("input, select") || event.metaKey || event.ctrlKey || event.altKey) return;
    if (event.key.toLowerCase() === "f" && !event.repeat) {
      expand.click();
      return;
    }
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
