(() => {
  "use strict";

  document.documentElement.classList.add("js");

  const documents = {
    slide: {
      label: "Slides",
      count: 30,
      pdf: "slide.pdf",
      download: "ConfigStream-Slides.pdf",
      alt: "ConfigStream presentation slide",
      chapters: [
        [1, "Cover"],
        [2, "Outline"],
        [4, "Introduction"],
        [7, "Architecture and design"],
        [8, "Data flow"],
        [9, "Fault tolerance"],
        [11, "Verify and serve"],
        [14, "Data sources"],
        [15, "Data transformation"],
        [17, "Deploying on K3s"],
        [18, "Membership mask"],
        [19, "Replay and publication"],
        [21, "Results"],
        [22, "Terraform and Spark"],
        [24, "Storage and memory"],
        [25, "Streaming backlog"],
        [27, "Conclusion"],
        [29, "Key takeaways"],
      ],
    },
    report: {
      label: "Report",
      count: 41,
      pdf: "report.pdf",
      download: "ConfigStream-Report.pdf",
      alt: "ConfigStream project report page",
      chapters: [
        [1, "Title page"],
        [2, "Abstract"],
        [3, "Contents"],
        [4, "Problem definition"],
        [11, "System design"],
        [16, "Implementation"],
        [30, "Discussion"],
        [36, "Appendix"],
        [40, "References"],
      ],
    },
  };

  const viewer = document.querySelector("#documents");
  if (!viewer) return;

  const preview = document.querySelector("#preview");
  const pageLink = document.querySelector("#pdf-page");
  const pageInput = document.querySelector("#page");
  const pageCount = document.querySelector("#count");
  const status = document.querySelector("#page-status");
  const previous = document.querySelector("#prev-page");
  const next = document.querySelector("#next-page");
  const save = document.querySelector("#save");
  const fallback = document.querySelector("#fallback");
  const chapters = document.querySelector("#chapters");
  const chapterPicker = document.querySelector("#chapter-picker");
  const fullscreen = document.querySelector("#fullscreen");
  const slideTab = document.querySelector("#slides-tab");
  const reportTab = document.querySelector("#report-tab");
  const progress = document.querySelector("#scroll-progress");
  const hero = document.querySelector(".hero");

  let documentKey = "slide";
  let currentPage = 1;
  let expanded = false;
  let requestedPreview = "";

  function updateScrollProgress() {
    if (!progress) return;
    const distance = document.documentElement.scrollHeight - window.innerHeight;
    progress.style.transform = `scaleX(${distance > 0 ? window.scrollY / distance : 0})`;
  }

  function revealSections() {
    const sections = document.querySelectorAll(".reveal");
    if (!("IntersectionObserver" in window)) {
      sections.forEach((section) => section.classList.add("is-visible"));
      return;
    }
    const observer = new IntersectionObserver((entries, currentObserver) => {
      entries.forEach((entry) => {
        if (!entry.isIntersecting) return;
        entry.target.classList.add("is-visible");
        currentObserver.unobserve(entry.target);
      });
    }, { threshold: 0.08 });
    sections.forEach((section) => observer.observe(section));
  }

  function setupHeroMotion() {
    if (!hero || !window.matchMedia("(pointer: fine)").matches) return;
    hero.addEventListener("pointermove", (event) => {
      const bounds = hero.getBoundingClientRect();
      const x = (event.clientX - bounds.left) / bounds.width - 0.5;
      const y = (event.clientY - bounds.top) / bounds.height - 0.5;
      hero.style.setProperty("--pointer-x", x.toFixed(3));
      hero.style.setProperty("--pointer-y", y.toFixed(3));
    });
    hero.addEventListener("pointerleave", () => {
      hero.style.setProperty("--pointer-x", "0");
      hero.style.setProperty("--pointer-y", "0");
    });
  }

  const clamp = (value, min, max) => Math.min(Math.max(value, min), max);

  function pageNumber(value) {
    const parsed = Number.parseInt(String(value).trim(), 10);
    return Number.isFinite(parsed) ? parsed : currentPage;
  }

  function pagePath(key, page) {
    return `preview/${key}-${String(page).padStart(2, "0")}.jpg`;
  }

  function setPreviewFallback(isMissing) {
    if (preview) preview.hidden = isMissing;
    if (fallback) fallback.hidden = !isMissing;
  }

  function chapterForPage(page) {
    const entries = documents[documentKey].chapters;
    let active = entries[0];
    for (const entry of entries) {
      if (entry[0] <= page) active = entry;
      else break;
    }
    return active;
  }

  function renderChapters() {
    const entries = documents[documentKey].chapters;
    if (chapters) {
      chapters.replaceChildren(
        ...entries.map(([page, title]) => {
          const item = document.createElement("li");
          const button = document.createElement("button");
          const number = document.createElement("span");
          number.textContent = String(page).padStart(2, "0");
          button.type = "button";
          button.append(number, document.createTextNode(title));
          button.addEventListener("click", () => setPage(page));
          item.append(button);
          return item;
        }),
      );
    }
    if (chapterPicker) {
      chapterPicker.replaceChildren(
        ...entries.map(([page, title]) => {
          const option = document.createElement("option");
          option.value = String(page);
          option.textContent = `${String(page).padStart(2, "0")} · ${title}`;
          return option;
        }),
      );
      chapterPicker.onchange = () => setPage(pageNumber(chapterPicker.value));
    }
  }

  function updateActiveChapter() {
    const activePage = chapterForPage(currentPage)[0];
    chapters?.querySelectorAll("button").forEach((button, index) => {
      const isCurrent = documents[documentKey].chapters[index][0] === activePage;
      if (isCurrent) button.setAttribute("aria-current", "true");
      else button.removeAttribute("aria-current");
    });
    if (chapterPicker) chapterPicker.value = String(activePage);
  }

  function setPage(value, { focus = false } = {}) {
    const definition = documents[documentKey];
    currentPage = clamp(pageNumber(value), 1, definition.count);
    const source = pagePath(documentKey, currentPage);
    viewer.dataset.doc = documentKey;
    if (pageInput) pageInput.value = String(currentPage);
    if (pageCount) pageCount.textContent = String(definition.count);
    if (previous) previous.disabled = currentPage === 1;
    if (next) next.disabled = currentPage === definition.count;
    if (pageLink) {
      pageLink.href = `${definition.pdf}#page=${currentPage}`;
      pageLink.setAttribute("aria-label", `Open ${definition.label.toLowerCase()} page ${currentPage} as PDF`);
    }
    if (save) {
      save.href = definition.pdf;
      save.download = definition.download;
      save.setAttribute("aria-label", `Download ${definition.label.toLowerCase()}`);
      save.title = `Download ${definition.label.toLowerCase()}`;
    }
    if (preview) {
      preview.alt = `${definition.alt}, page ${currentPage}`;
      requestedPreview = source;
      preview.classList.remove("page-swap");
      requestAnimationFrame(() => preview.classList.add("page-swap"));
      preview.src = source;
    }
    setPreviewFallback(false);
    updateActiveChapter();
    if (status) status.textContent = `${definition.label}, page ${currentPage} of ${definition.count}`;
    if (focus) pageInput?.focus();
  }

  function setDocument(key) {
    if (!documents[key] || key === documentKey) return;
    documentKey = key;
    currentPage = 1;
    slideTab?.setAttribute("aria-pressed", String(key === "slide"));
    reportTab?.setAttribute("aria-pressed", String(key === "report"));
    renderChapters();
    setPage(1);
  }

  function setExpanded(value) {
    expanded = Boolean(value);
    document.body.classList.toggle("expanded", expanded);
    viewer.classList.toggle("expanded", expanded);
    if (fullscreen) {
      fullscreen.setAttribute("aria-label", expanded ? "Close expanded viewer" : "Expand viewer");
      fullscreen.title = expanded ? "Close expanded viewer (Esc)" : "Expand viewer";
      fullscreen.querySelector("use")?.setAttribute("href", expanded ? "#collapse" : "#expand");
    }
  }

  previous?.addEventListener("click", () => setPage(currentPage - 1));
  next?.addEventListener("click", () => setPage(currentPage + 1));
  slideTab?.addEventListener("click", () => setDocument("slide"));
  reportTab?.addEventListener("click", () => setDocument("report"));
  fullscreen?.addEventListener("click", () => setExpanded(!expanded));
  preview?.addEventListener("load", () => {
    if (preview.getAttribute("src") === requestedPreview) setPreviewFallback(false);
  });
  preview?.addEventListener("error", () => {
    if (preview.getAttribute("src") === requestedPreview) setPreviewFallback(true);
  });

  pageInput?.addEventListener("change", () => setPage(pageInput.value, { focus: true }));
  pageInput?.addEventListener("keydown", (event) => {
    if (event.key === "Enter") {
      event.preventDefault();
      setPage(pageInput.value, { focus: true });
    }
  });

  document.addEventListener("keydown", (event) => {
    const target = event.target;
    const typing = target instanceof HTMLInputElement || target instanceof HTMLSelectElement || target instanceof HTMLTextAreaElement;
    if (event.key === "Escape" && expanded) {
      event.preventDefault();
      setExpanded(false);
      fullscreen?.focus();
      return;
    }
    if (typing || event.altKey || event.ctrlKey || event.metaKey) return;
    if (event.key === "ArrowLeft" || event.key === "ArrowUp") {
      event.preventDefault();
      setPage(currentPage - 1);
    } else if (event.key === "ArrowRight" || event.key === "ArrowDown" || event.key === " ") {
      event.preventDefault();
      setPage(currentPage + 1);
    } else if (event.key === "Home") {
      event.preventDefault();
      setPage(1);
    } else if (event.key === "End") {
      event.preventDefault();
      setPage(documents[documentKey].count);
    }
  });

  window.addEventListener("scroll", updateScrollProgress, { passive: true });
  window.addEventListener("resize", updateScrollProgress, { passive: true });
  renderChapters();
  setPage(1);
  revealSections();
  setupHeroMotion();
  updateScrollProgress();
})();
