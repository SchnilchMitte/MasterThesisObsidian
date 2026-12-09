"use strict";
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);

// src/main.ts
var main_exports = {};
__export(main_exports, {
  default: () => SidenPlugin
});
module.exports = __toCommonJS(main_exports);
var import_obsidian7 = require("obsidian");

// src/editor/markdown-extension.ts
var import_state = require("@codemirror/state");
var import_view = require("@codemirror/view");
var import_obsidian = require("obsidian");
function markdownPathForEditor(editorView, plugin) {
  let path = null;
  plugin.app.workspace.iterateAllLeaves((leaf) => {
    if (path || !(leaf.view instanceof import_obsidian.MarkdownView) || !leaf.view.file) return;
    const codeMirror = leaf.view.editor.cm;
    if (codeMirror === editorView) path = leaf.view.file.path;
  });
  return path;
}
function visibleAnnotations(view, plugin) {
  const path = markdownPathForEditor(view, plugin);
  if (!path) return [];
  return plugin.store.forSource(path).filter(
    (annotation) => annotation.anchor.kind === "markdown" && (annotation.status !== "resolved" || plugin.settings.showResolved)
  ).sort(
    (a, b) => a.anchor.startOffset - b.anchor.startOffset
  );
}
function buildHighlights(view, plugin) {
  const builder = new import_state.RangeSetBuilder();
  if (!plugin.settings.showHighlights) return builder.finish();
  for (const annotation of visibleAnnotations(view, plugin)) {
    const anchor = annotation.anchor;
    const from = Math.max(0, Math.min(anchor.startOffset, view.state.doc.length));
    const to = Math.max(from, Math.min(anchor.endOffset, view.state.doc.length));
    if (to <= from) continue;
    builder.add(
      from,
      to,
      import_view.Decoration.mark({
        class: `siden-highlight siden-highlight-${plugin.settings.highlightStyle}`,
        attributes: { "data-siden-id": annotation.id }
      })
    );
  }
  return builder.finish();
}
function measureContentColumn(view) {
  const sizer = view.dom.querySelector(".cm-sizer") ?? view.contentDOM;
  const sizerRect = sizer.getBoundingClientRect();
  const editorRect = view.dom.getBoundingClientRect();
  return new DOMRect(
    Math.max(editorRect.left, sizerRect.left),
    sizerRect.top,
    Math.min(editorRect.right, sizerRect.right) - Math.max(editorRect.left, sizerRect.left),
    sizerRect.height
  );
}
function choosePlacement(view, plugin) {
  const editorRect = view.dom.getBoundingClientRect();
  const contentRect = measureContentColumn(view);
  const gap = 10;
  const edge = 8;
  const leftWidth = Math.max(0, contentRect.left - editorRect.left - gap - edge);
  const rightWidth = Math.max(
    0,
    editorRect.right - contentRect.right - gap - edge
  );
  const side = plugin.settings.marginSide === "auto" ? leftWidth > rightWidth ? "left" : "right" : plugin.settings.marginSide;
  const available = side === "left" ? leftWidth : rightWidth;
  if (available < 72) return null;
  const width = Math.min(plugin.settings.marginWidth, available);
  return {
    side,
    width,
    left: side === "left" ? contentRect.left - editorRect.left - gap - width : contentRect.right - editorRect.left + gap
  };
}
function createMarginCard(annotation, plugin, width) {
  const card = createDiv();
  card.className = "siden-margin-card siden-margin-card-live";
  card.classList.toggle(
    "siden-force-word-breaks",
    plugin.settings.forceLongWordBreaks
  );
  card.dataset.sidenId = annotation.id;
  card.tabIndex = 0;
  card.setAttribute("role", "button");
  card.textContent = annotation.body;
  card.style.width = `${Math.floor(width)}px`;
  card.setAttribute("aria-label", `Open annotation: ${annotation.body}`);
  card.addEventListener("click", (event) => {
    event.preventDefault();
    event.stopPropagation();
    void plugin.activateAnnotation(annotation.id);
  });
  card.addEventListener("keydown", (event) => {
    if (event.key !== "Enter" && event.key !== " ") return;
    event.preventDefault();
    event.stopPropagation();
    void plugin.activateAnnotation(annotation.id);
  });
  return card;
}
function renderMargins(view, plugin, layer) {
  layer.empty();
  if (!plugin.settings.showMargins || plugin.areMarginsSuppressed() || view.dom.clientWidth < 320) {
    return;
  }
  const placement = choosePlacement(view, plugin);
  if (!placement) return;
  const editorRect = view.dom.getBoundingClientRect();
  const entries = visibleAnnotations(view, plugin).filter(
    (annotation) => annotation.status !== "orphaned" && annotation.anchor.kind === "markdown" && annotation.anchor.startOffset <= view.state.doc.length
  ).map((annotation) => {
    const anchor = annotation.anchor;
    const coordinates = view.coordsAtPos(anchor.startOffset);
    return coordinates ? {
      annotation,
      desiredTop: coordinates.top - editorRect.top
    } : null;
  }).filter(
    (entry) => Boolean(entry)
  ).sort((a, b) => a.desiredTop - b.desiredTop);
  let nextTop = 6;
  for (const entry of entries) {
    if (entry.desiredTop < -200 || entry.desiredTop > editorRect.height + 200) {
      continue;
    }
    const card = createMarginCard(entry.annotation, plugin, placement.width);
    card.style.left = `${Math.floor(placement.left)}px`;
    layer.appendChild(card);
    const top = Math.max(6, entry.desiredTop, nextTop);
    card.style.top = `${Math.floor(top)}px`;
    nextTop = top + card.getBoundingClientRect().height + 8;
  }
}
async function mapChangedAnchors(update, plugin) {
  if (!update.docChanged) return;
  const path = markdownPathForEditor(update.view, plugin);
  if (!path) return;
  for (const annotation of plugin.store.forSource(path)) {
    if (annotation.anchor.kind !== "markdown") continue;
    const anchor = annotation.anchor;
    const startOffset = update.changes.mapPos(anchor.startOffset, 1);
    const endOffset = update.changes.mapPos(anchor.endOffset, -1);
    const selected = update.state.sliceDoc(startOffset, endOffset);
    const isOrphaned = endOffset <= startOffset || selected.length === 0;
    const startLine = update.state.doc.lineAt(startOffset);
    const endLine = update.state.doc.lineAt(endOffset);
    const documentText = update.state.doc.toString();
    await plugin.store.update(annotation.id, {
      status: isOrphaned ? "orphaned" : annotation.status,
      anchor: {
        ...anchor,
        startOffset,
        endOffset,
        startLine: startLine.number - 1,
        startCharacter: startOffset - startLine.from,
        endLine: endLine.number - 1,
        endCharacter: endOffset - endLine.from,
        quote: isOrphaned ? anchor.quote : {
          exact: selected,
          prefix: documentText.slice(
            Math.max(0, startOffset - 64),
            startOffset
          ),
          suffix: documentText.slice(endOffset, endOffset + 64)
        }
      }
    });
  }
}
function createMarkdownExtension(plugin) {
  return import_view.ViewPlugin.fromClass(
    class {
      constructor(view) {
        this.view = view;
        this.revision = plugin.editorRevision;
        this.decorations = buildHighlights(view, plugin);
        this.marginLayer = view.dom.createDiv({
          cls: "siden-editor-margin-layer"
        });
        this.resizeObserver = new ResizeObserver(() => this.scheduleMargins());
        this.resizeObserver.observe(view.dom);
        view.scrollDOM.addEventListener("scroll", this.handleScroll, {
          passive: true
        });
        this.scheduleMargins();
      }
      decorations;
      revision;
      marginLayer;
      resizeObserver;
      renderFrame = 0;
      update(update) {
        if (update.docChanged) void mapChangedAnchors(update, plugin);
        const revisionChanged = this.revision !== plugin.editorRevision;
        if (update.docChanged || update.viewportChanged || revisionChanged) {
          this.revision = plugin.editorRevision;
          this.decorations = buildHighlights(update.view, plugin);
          this.scheduleMargins();
        }
      }
      destroy() {
        cancelAnimationFrame(this.renderFrame);
        this.resizeObserver.disconnect();
        this.view.scrollDOM.removeEventListener("scroll", this.handleScroll);
        this.marginLayer.remove();
      }
      handleScroll = () => this.scheduleMargins();
      scheduleMargins() {
        window.cancelAnimationFrame(this.renderFrame);
        this.renderFrame = window.requestAnimationFrame(
          () => renderMargins(this.view, plugin, this.marginLayer)
        );
      }
    },
    {
      decorations: (instance) => instance.decorations,
      eventHandlers: {
        click(event) {
          const target = event.target;
          const highlight = target.closest("[data-siden-id]");
          if (!highlight?.dataset.sidenId) return false;
          void plugin.activateAnnotation(highlight.dataset.sidenId);
          return true;
        }
      }
    }
  );
}

// src/pdf/pdf-adapter.ts
var import_obsidian2 = require("obsidian");

// src/pdf/geometry.ts
function clamp(value, minimum = 0, maximum = 1) {
  return Math.min(maximum, Math.max(minimum, value));
}
function normalizeRectangle(rectangle, page) {
  const width = page.right - page.left;
  const height = page.bottom - page.top;
  if (width <= 0 || height <= 0) return null;
  const left = clamp((rectangle.left - page.left) / width);
  const top = clamp((rectangle.top - page.top) / height);
  const right = clamp((rectangle.right - page.left) / width);
  const bottom = clamp((rectangle.bottom - page.top) / height);
  if (right <= left || bottom <= top) return null;
  return { left, top, right, bottom };
}
function rectangleCss(rectangle, coordinateSpace) {
  if (coordinateSpace === "normalized") {
    const percent = (value) => `${Number((value * 100).toFixed(6))}%`;
    return {
      left: percent(rectangle.left),
      top: percent(rectangle.top),
      width: percent(rectangle.right - rectangle.left),
      height: percent(rectangle.bottom - rectangle.top)
    };
  }
  return {
    left: `${rectangle.left}px`,
    top: `${rectangle.top}px`,
    width: `${rectangle.right - rectangle.left}px`,
    height: `${rectangle.bottom - rectangle.top}px`
  };
}

// src/pdf/pdf-adapter.ts
var PdfAdapter = class {
  constructor(plugin) {
    this.plugin = plugin;
  }
  observer = null;
  renderScheduled = false;
  legacyMigrations = /* @__PURE__ */ new Set();
  start() {
    this.observer = new MutationObserver(() => {
      if (this.renderScheduled) return;
      this.renderScheduled = true;
      window.requestAnimationFrame(() => {
        this.renderScheduled = false;
        this.renderVisibleHighlights();
      });
    });
    this.observe();
    this.plugin.register(() => this.observer?.disconnect());
  }
  captureSelection() {
    const file = this.plugin.app.workspace.getActiveFile();
    const selection = window.getSelection();
    if (!file || file.extension !== "pdf" || !selection || selection.rangeCount === 0) {
      return null;
    }
    const exact = selection.toString().trim();
    if (!exact) return null;
    const range = selection.getRangeAt(0);
    const commonElement = range.commonAncestorContainer.instanceOf(HTMLElement) ? range.commonAncestorContainer : range.commonAncestorContainer.parentElement;
    const startElement = range.startContainer.instanceOf(HTMLElement) ? range.startContainer : range.startContainer.parentElement;
    const page = (commonElement ?? startElement)?.closest(
      ".page[data-page-number], .pdf-page[data-page-number], [data-page-number]"
    );
    if (!page) return null;
    const pageNumber = this.readPageNumber(page);
    if (!Number.isFinite(pageNumber)) return null;
    const pageRect = page.getBoundingClientRect();
    const rectangles = Array.from(range.getClientRects()).filter((rect) => rect.width > 0 && rect.height > 0).map(
      (rect) => normalizeRectangle(rect, {
        left: pageRect.left,
        top: pageRect.top,
        right: pageRect.right,
        bottom: pageRect.bottom
      })
    ).filter(
      (rectangle) => rectangle !== null
    );
    const context = range.commonAncestorContainer.textContent ?? exact;
    const occurrence = context.indexOf(exact);
    return {
      sourcePath: file.path,
      anchor: {
        kind: "pdf",
        page: pageNumber,
        coordinateSpace: "normalized",
        quote: {
          exact,
          prefix: occurrence >= 0 ? context.slice(Math.max(0, occurrence - 48), occurrence) : "",
          suffix: occurrence >= 0 ? context.slice(occurrence + exact.length, occurrence + exact.length + 48) : ""
        },
        rectangles
      }
    };
  }
  isPdfContext(target) {
    return target instanceof HTMLElement && Boolean(
      target.closest(
        '[data-type="pdf"], .pdf-viewer, .pdf-viewer-container, .pdf-container, .pdf-embed, .pdf-page, .page[data-page-number]'
      )
    );
  }
  async navigate(annotation) {
    if (annotation.anchor.kind !== "pdf") return;
    const file = this.plugin.app.vault.getAbstractFileByPath(annotation.sourcePath);
    if (!(file instanceof import_obsidian2.TFile)) {
      new import_obsidian2.Notice(`PDF not found: ${annotation.sourcePath}`);
      return;
    }
    await this.plugin.app.workspace.getLeaf(false).openFile(file, {
      eState: { subpath: `#page=${annotation.anchor.page}` }
    });
    window.setTimeout(() => this.renderVisibleHighlights(annotation.id), 250);
  }
  renderVisibleHighlights(activeId) {
    this.observer?.disconnect();
    try {
      document.querySelectorAll(".siden-pdf-highlight-layer").forEach((layer) => layer.remove());
      if (!this.plugin.settings.showHighlights) return;
      const file = this.plugin.app.workspace.getActiveFile();
      if (!file || file.extension !== "pdf") return;
      const annotations = this.plugin.store.forSource(file.path).filter(
        (annotation) => annotation.anchor.kind === "pdf" && (annotation.status !== "resolved" || this.plugin.settings.showResolved)
      );
      for (const annotation of annotations) {
        this.renderAnnotation(annotation, activeId);
      }
    } finally {
      this.observe();
    }
  }
  observe() {
    this.observer?.observe(document.body, { childList: true, subtree: true });
  }
  readPageNumber(page) {
    const fromData = Number(page.dataset.pageNumber);
    if (Number.isFinite(fromData) && fromData > 0) return fromData;
    const labelled = page.getAttribute("aria-label")?.match(/\d+/)?.[0];
    if (labelled) return Number(labelled);
    const fromId = page.id.match(/(\d+)$/)?.[1];
    return fromId ? Number(fromId) : Number.NaN;
  }
  renderAnnotation(annotation, activeId) {
    if (annotation.anchor.kind !== "pdf") return;
    const page = document.querySelector(
      `.pdf-viewer .page[data-page-number="${annotation.anchor.page}"], .page[data-page-number="${annotation.anchor.page}"]`
    );
    if (!page || page.querySelector(`[data-siden-pdf-id="${annotation.id}"]`)) return;
    const recovered = annotation.anchor.coordinateSpace === "normalized" ? null : this.recoverLegacyGeometry(page, annotation);
    const rectangles = recovered ?? annotation.anchor.rectangles;
    const coordinateSpace = recovered ? "normalized" : annotation.anchor.coordinateSpace ?? "css-pixels";
    const layer = page.createDiv({
      cls: `siden-pdf-highlight-layer${activeId === annotation.id ? " is-active" : ""}`,
      attr: { "data-siden-pdf-id": annotation.id }
    });
    for (const rectangle of rectangles) {
      const mark = layer.createDiv({ cls: "siden-pdf-highlight" });
      const style = rectangleCss(rectangle, coordinateSpace);
      mark.style.left = style.left;
      mark.style.top = style.top;
      mark.style.width = style.width;
      mark.style.height = style.height;
    }
    layer.addEventListener("click", () => void this.plugin.activateAnnotation(annotation.id));
  }
  recoverLegacyGeometry(page, annotation) {
    if (annotation.anchor.kind !== "pdf" || this.legacyMigrations.has(annotation.id)) {
      return null;
    }
    const textLayer = page.querySelector(".textLayer") ?? page;
    const walker = document.createTreeWalker(
      textLayer,
      NodeFilter.SHOW_TEXT,
      {
        acceptNode(node) {
          return node.parentElement?.closest(".siden-pdf-highlight-layer") ? NodeFilter.FILTER_REJECT : NodeFilter.FILTER_ACCEPT;
        }
      }
    );
    const nodes = [];
    let text = "";
    let current;
    while (current = walker.nextNode()) {
      const value = current.nodeValue ?? "";
      nodes.push({
        node: current,
        start: text.length,
        end: text.length + value.length
      });
      text += value;
    }
    const start = this.locateQuote(text, annotation.anchor.quote);
    if (start < 0) return null;
    const end = start + annotation.anchor.quote.exact.length;
    const startNode = nodes.find(
      (entry) => entry.start <= start && entry.end > start
    );
    const endNode = nodes.find(
      (entry) => entry.start < end && entry.end >= end
    );
    if (!startNode || !endNode) return null;
    const range = document.createRange();
    range.setStart(startNode.node, start - startNode.start);
    range.setEnd(endNode.node, end - endNode.start);
    const pageRect = page.getBoundingClientRect();
    const rectangles = Array.from(range.getClientRects()).map(
      (rectangle) => normalizeRectangle(rectangle, {
        left: pageRect.left,
        top: pageRect.top,
        right: pageRect.right,
        bottom: pageRect.bottom
      })
    ).filter(
      (rectangle) => rectangle !== null
    );
    if (rectangles.length === 0) return null;
    this.legacyMigrations.add(annotation.id);
    void this.plugin.store.update(annotation.id, {
      anchor: {
        ...annotation.anchor,
        coordinateSpace: "normalized",
        rectangles
      }
    }).finally(() => this.legacyMigrations.delete(annotation.id));
    return rectangles;
  }
  locateQuote(text, quote) {
    const candidates = [];
    let cursor = 0;
    while (cursor <= text.length) {
      const found = text.indexOf(quote.exact, cursor);
      if (found < 0) break;
      candidates.push(found);
      cursor = found + Math.max(1, quote.exact.length);
    }
    const contextual = candidates.filter((candidate) => {
      const prefix = quote.prefix ?? "";
      const suffix = quote.suffix ?? "";
      return (!prefix || text.slice(Math.max(0, candidate - prefix.length), candidate).endsWith(prefix)) && (!suffix || text.slice(
        candidate + quote.exact.length,
        candidate + quote.exact.length + suffix.length
      ).startsWith(suffix));
    });
    if (contextual.length === 1) return contextual[0];
    return candidates.length === 1 ? candidates[0] : -1;
  }
};

// src/reading/reading-renderer.ts
var previewStates = /* @__PURE__ */ new Set();
function textSegments(root) {
  const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT, {
    acceptNode(node2) {
      const parent = node2.parentElement;
      if (!parent || parent.closest(
        ".siden-reading-margin-layer, code, pre, script, style, .math"
      )) {
        return NodeFilter.FILTER_REJECT;
      }
      return NodeFilter.FILTER_ACCEPT;
    }
  });
  const segments = [];
  let text = "";
  let node;
  while (node = walker.nextNode()) {
    const value = node.nodeValue ?? "";
    segments.push({
      node,
      start: text.length,
      end: text.length + value.length
    });
    text += value;
  }
  return { text, segments };
}
function locateQuote(text, quote) {
  const candidates = [];
  let cursor = 0;
  while (cursor <= text.length) {
    const found = text.indexOf(quote.exact, cursor);
    if (found < 0) break;
    candidates.push(found);
    cursor = found + Math.max(1, quote.exact.length);
  }
  const contextual = candidates.filter((candidate) => {
    const prefix = quote.prefix ?? "";
    const suffix = quote.suffix ?? "";
    return (!prefix || text.slice(Math.max(0, candidate - prefix.length), candidate).endsWith(prefix)) && (!suffix || text.slice(
      candidate + quote.exact.length,
      candidate + quote.exact.length + suffix.length
    ).startsWith(suffix));
  });
  if (contextual.length === 1) return contextual[0];
  return candidates.length === 1 ? candidates[0] : -1;
}
function highlightOccurrence(root, annotation, plugin) {
  if (annotation.anchor.kind !== "markdown") return null;
  const existing = root.querySelector(
    `[data-siden-id="${annotation.id}"]`
  );
  if (existing) return existing;
  const { text, segments } = textSegments(root);
  const start = locateQuote(text, annotation.anchor.quote);
  if (start < 0) return null;
  const end = start + annotation.anchor.quote.exact.length;
  let firstMark = null;
  for (const segment of segments) {
    const from = Math.max(start, segment.start);
    const to = Math.min(end, segment.end);
    if (from >= to || !segment.node.parentNode) continue;
    const range = document.createRange();
    range.setStart(segment.node, from - segment.start);
    range.setEnd(segment.node, to - segment.start);
    const mark = createEl("mark");
    mark.className = `siden-highlight siden-highlight-${plugin.settings.highlightStyle}`;
    mark.dataset.sidenId = annotation.id;
    mark.addEventListener(
      "click",
      () => void plugin.activateAnnotation(annotation.id)
    );
    range.surroundContents(mark);
    firstMark ??= mark;
  }
  return firstMark;
}
function findAnchor(root, annotation) {
  const highlighted = root.querySelector(
    `[data-siden-id="${annotation.id}"]`
  );
  if (highlighted) return highlighted;
  if (annotation.anchor.kind !== "markdown") return null;
  const { text, segments } = textSegments(root);
  const start = locateQuote(text, annotation.anchor.quote);
  const segment = segments.find(
    (candidate) => candidate.start <= start && candidate.end > start
  );
  return segment?.node.parentElement ?? null;
}
function ensurePreviewState(preview, plugin) {
  const existing = [...previewStates].find(
    (state2) => state2.preview === preview
  );
  if (existing) return existing;
  preview.addClass("siden-reading-preview");
  const layer = preview.createDiv({ cls: "siden-reading-margin-layer" });
  const state = {
    plugin,
    preview,
    layer,
    observer: new ResizeObserver(() => schedulePreview(state)),
    frame: 0
  };
  state.observer.observe(preview);
  previewStates.add(state);
  plugin.register(() => destroyPreviewState(state));
  return state;
}
function destroyPreviewState(state) {
  cancelAnimationFrame(state.frame);
  state.observer.disconnect();
  state.layer.remove();
  previewStates.delete(state);
}
function schedulePreview(state) {
  window.cancelAnimationFrame(state.frame);
  state.frame = window.requestAnimationFrame(() => renderPreviewMargins(state));
}
function measurePlacement(state) {
  const { preview, plugin } = state;
  const previewRect = preview.getBoundingClientRect();
  const sizer = preview.querySelector(".markdown-preview-sizer") ?? preview;
  const contentRect = sizer.getBoundingClientRect();
  const gap = 10;
  const edge = 8;
  const leftWidth = Math.max(
    0,
    contentRect.left - previewRect.left - gap - edge
  );
  const rightWidth = Math.max(
    0,
    previewRect.right - contentRect.right - gap - edge
  );
  const side = plugin.settings.marginSide === "auto" ? leftWidth > rightWidth ? "left" : "right" : plugin.settings.marginSide;
  const available = side === "left" ? leftWidth : rightWidth;
  if (available < 72) return null;
  const width = Math.min(plugin.settings.marginWidth, available);
  return {
    width,
    left: side === "left" ? contentRect.left - previewRect.left - gap - width : contentRect.right - previewRect.left + gap
  };
}
function renderPreviewMargins(state) {
  const { preview, layer, plugin } = state;
  if (!preview.isConnected) {
    destroyPreviewState(state);
    return;
  }
  layer.empty();
  layer.style.height = `${preview.scrollHeight}px`;
  if (!plugin.settings.showMargins || plugin.areMarginsSuppressed()) return;
  const placement = measurePlacement(state);
  if (!placement) return;
  const filePath = preview.dataset.sidenSourcePath;
  if (!filePath) return;
  const previewRect = preview.getBoundingClientRect();
  const entries = plugin.store.forSource(filePath).filter(
    (annotation) => annotation.anchor.kind === "markdown" && annotation.status !== "orphaned" && (annotation.status !== "resolved" || plugin.settings.showResolved)
  ).map((annotation) => {
    const anchor = findAnchor(preview, annotation);
    return anchor ? {
      annotation,
      desiredTop: anchor.getBoundingClientRect().top - previewRect.top + preview.scrollTop
    } : null;
  }).filter(
    (entry) => Boolean(entry)
  ).sort((a, b) => a.desiredTop - b.desiredTop);
  let nextTop = 6;
  for (const entry of entries) {
    const card = layer.createDiv({
      cls: `siden-margin-card siden-margin-card-reading${plugin.settings.forceLongWordBreaks ? " siden-force-word-breaks" : ""}`,
      text: entry.annotation.body,
      attr: {
        "data-siden-id": entry.annotation.id,
        tabindex: "0",
        role: "button",
        "aria-label": `Open annotation: ${entry.annotation.body}`
      }
    });
    card.style.left = `${Math.floor(placement.left)}px`;
    card.style.width = `${Math.floor(placement.width)}px`;
    const top = Math.max(entry.desiredTop, nextTop);
    card.style.top = `${Math.floor(top)}px`;
    card.addEventListener(
      "click",
      () => void plugin.activateAnnotation(entry.annotation.id)
    );
    card.addEventListener("keydown", (event) => {
      if (event.key !== "Enter" && event.key !== " ") return;
      event.preventDefault();
      void plugin.activateAnnotation(entry.annotation.id);
    });
    nextTop = top + card.getBoundingClientRect().height + 8;
  }
}
function refreshReadingMargins(plugin) {
  for (const state of previewStates) {
    if (state.plugin === plugin) schedulePreview(state);
  }
}
function processReadingView(element, context, plugin) {
  if (context.sourcePath.startsWith(".siden/")) return;
  const annotations = plugin.store.forSource(context.sourcePath).filter(
    (annotation) => annotation.anchor.kind === "markdown" && (annotation.status !== "resolved" || plugin.settings.showResolved)
  );
  for (const annotation of annotations) {
    if (plugin.settings.showHighlights) {
      highlightOccurrence(element, annotation, plugin);
    }
  }
  const preview = element.closest(".markdown-preview-view");
  if (!preview) return;
  preview.dataset.sidenSourcePath = context.sourcePath;
  schedulePreview(ensurePreviewState(preview, plugin));
}

// src/settings.ts
var import_obsidian3 = require("obsidian");
var DEFAULT_SETTINGS = {
  showHighlights: true,
  showMargins: true,
  showResolved: false,
  marginSide: "auto",
  marginWidth: 200,
  narrowPaneThreshold: 900,
  highlightColor: "#ffd54f",
  highlightOpacity: 0.35,
  highlightStyle: "both",
  forceLongWordBreaks: true
};
var SidenSettingTab = class extends import_obsidian3.PluginSettingTab {
  constructor(app, plugin) {
    super(app, plugin);
    this.plugin = plugin;
  }
  display() {
    const { containerEl } = this;
    containerEl.empty();
    new import_obsidian3.Setting(containerEl).setName("Show highlights").setDesc("Highlight annotated passages in Markdown and PDF documents.").addToggle(
      (toggle) => toggle.setValue(this.plugin.settings.showHighlights).onChange((value) => this.plugin.updateSettings({ showHighlights: value }))
    );
    new import_obsidian3.Setting(containerEl).setName("Show Markdown margins").setDesc("Display annotation cards beside Markdown in live preview and reading view.").addToggle(
      (toggle) => toggle.setValue(this.plugin.settings.showMargins).onChange((value) => this.plugin.updateSettings({ showMargins: value }))
    );
    new import_obsidian3.Setting(containerEl).setName("Show resolved annotations").addToggle(
      (toggle) => toggle.setValue(this.plugin.settings.showResolved).onChange((value) => this.plugin.updateSettings({ showResolved: value }))
    );
    new import_obsidian3.Setting(containerEl).setName("Margin side").addDropdown(
      (dropdown) => dropdown.addOptions({ auto: "Automatic", left: "Left", right: "Right" }).setValue(this.plugin.settings.marginSide).onChange(
        (value) => this.plugin.updateSettings({ marginSide: value })
      )
    );
    new import_obsidian3.Setting(containerEl).setName("Margin width").setDesc(`${this.plugin.settings.marginWidth}px`).addSlider(
      (slider) => slider.setLimits(160, 420, 10).setValue(this.plugin.settings.marginWidth).onChange((value) => this.plugin.updateSettings({ marginWidth: value }))
    );
    new import_obsidian3.Setting(containerEl).setName("Narrow pane threshold").setDesc("Margins automatically disappear below this editor width.").addSlider(
      (slider) => slider.setLimits(600, 1400, 50).setValue(this.plugin.settings.narrowPaneThreshold).onChange(
        (value) => this.plugin.updateSettings({ narrowPaneThreshold: value })
      )
    );
    new import_obsidian3.Setting(containerEl).setName("Highlight color").addColorPicker(
      (picker) => picker.setValue(this.plugin.settings.highlightColor).onChange((value) => this.plugin.updateSettings({ highlightColor: value }))
    );
    new import_obsidian3.Setting(containerEl).setName("Highlight opacity").addSlider(
      (slider) => slider.setLimits(0.1, 1, 0.05).setValue(this.plugin.settings.highlightOpacity).onChange(
        (value) => this.plugin.updateSettings({ highlightOpacity: value })
      )
    );
    new import_obsidian3.Setting(containerEl).setName("Highlight style").addDropdown(
      (dropdown) => dropdown.addOptions({
        background: "Background",
        underline: "Underline",
        both: "Background and underline"
      }).setValue(this.plugin.settings.highlightStyle).onChange(
        (value) => this.plugin.updateSettings({ highlightStyle: value })
      )
    );
    new import_obsidian3.Setting(containerEl).setName("Force breaks in long words").setDesc(
      "Break words, links, and code that are wider than a margin card instead of showing horizontal overflow."
    ).addToggle(
      (toggle) => toggle.setValue(this.plugin.settings.forceLongWordBreaks).onChange(
        (value) => this.plugin.updateSettings({ forceLongWordBreaks: value })
      )
    );
  }
};

// src/storage/annotation-store.ts
var import_obsidian4 = require("obsidian");

// src/domain/annotation.ts
var ANNOTATION_SCHEMA_VERSION = 1;
function assertAnnotation(value) {
  if (!value || typeof value !== "object") {
    throw new Error("Annotation must be an object.");
  }
  const annotation = value;
  if (annotation.schemaVersion !== ANNOTATION_SCHEMA_VERSION) {
    throw new Error(`Unsupported annotation schema: ${annotation.schemaVersion}`);
  }
  if (!annotation.id || typeof annotation.id !== "string") {
    throw new Error("Annotation id is required.");
  }
  if (!annotation.sourcePath || typeof annotation.sourcePath !== "string") {
    throw new Error("Annotation source path is required.");
  }
  if (annotation.sourceType !== "markdown" && annotation.sourceType !== "pdf") {
    throw new Error("Annotation source type is invalid.");
  }
  if (!["open", "resolved", "orphaned"].includes(annotation.status ?? "")) {
    throw new Error("Annotation status is invalid.");
  }
  if (typeof annotation.body !== "string") {
    throw new Error("Annotation body must be a string.");
  }
  if (!annotation.anchor || typeof annotation.anchor !== "object") {
    throw new Error("Annotation anchor is required.");
  }
  if (annotation.anchor.kind !== "markdown" && annotation.anchor.kind !== "pdf" && annotation.anchor.kind !== "document") {
    throw new Error("Annotation anchor kind is invalid.");
  }
  if (annotation.sourceType === "markdown" && annotation.anchor.kind === "pdf") {
    throw new Error("A Markdown source cannot use a PDF anchor.");
  }
  if (annotation.sourceType === "pdf" && annotation.anchor.kind === "markdown") {
    throw new Error("A PDF source cannot use a Markdown anchor.");
  }
}

// src/storage/annotation-markdown.ts
var ANCHOR_START = "<!-- siden:anchor -->";
var ANCHOR_END = "<!-- /siden:anchor -->";
function scalar(value) {
  return typeof value === "number" ? String(value) : JSON.stringify(value);
}
function parseScalar(value) {
  const trimmed = value.trim();
  try {
    return JSON.parse(trimmed);
  } catch {
    return trimmed;
  }
}
function requiredString(metadata, key) {
  const value = metadata[key];
  if (typeof value !== "string") {
    throw new Error(`Annotation metadata "${key}" must be a string.`);
  }
  return value;
}
function parseFrontmatter(source) {
  if (!source.startsWith("---\n")) {
    throw new Error("Annotation file is missing frontmatter.");
  }
  const end = source.indexOf("\n---\n", 4);
  if (end < 0) {
    throw new Error("Annotation frontmatter is not closed.");
  }
  const metadata = {};
  for (const line of source.slice(4, end).split("\n")) {
    if (!line.trim()) continue;
    const separator = line.indexOf(":");
    if (separator < 1) {
      throw new Error(`Invalid frontmatter line: ${line}`);
    }
    metadata[line.slice(0, separator).trim()] = parseScalar(
      line.slice(separator + 1)
    );
  }
  return { metadata, remainder: source.slice(end + 5) };
}
function serializeAnnotation(annotation) {
  assertAnnotation(annotation);
  const frontmatter = [
    "---",
    `siden-schema: ${annotation.schemaVersion}`,
    `id: ${scalar(annotation.id)}`,
    `source: ${scalar(annotation.sourcePath)}`,
    `source-type: ${scalar(annotation.sourceType)}`,
    `status: ${scalar(annotation.status)}`,
    `created: ${scalar(annotation.createdAt)}`,
    `updated: ${scalar(annotation.updatedAt)}`,
    "---"
  ].join("\n");
  return `${frontmatter}

# Annotation

${annotation.body.trimEnd()}

${ANCHOR_START}

## Anchor metadata

\`\`\`json
${JSON.stringify(annotation.anchor, null, 2)}
\`\`\`

${ANCHOR_END}
`;
}
function parseAnnotation(source) {
  const { metadata, remainder } = parseFrontmatter(
    source.replaceAll("\r\n", "\n")
  );
  const anchorStart = remainder.lastIndexOf(ANCHOR_START);
  const anchorEnd = remainder.lastIndexOf(ANCHOR_END);
  if (anchorStart < 0 || anchorEnd <= anchorStart) {
    throw new Error("Annotation anchor metadata is missing.");
  }
  const anchorSection = remainder.slice(anchorStart, anchorEnd);
  const codeStart = anchorSection.indexOf("```json\n");
  const codeEnd = anchorSection.lastIndexOf("\n```");
  if (codeStart < 0 || codeEnd <= codeStart) {
    throw new Error("Annotation anchor JSON is missing.");
  }
  const anchor = JSON.parse(
    anchorSection.slice(codeStart + "```json\n".length, codeEnd)
  );
  const content = remainder.slice(0, anchorStart).trim();
  const heading = "# Annotation";
  if (!content.startsWith(heading)) {
    throw new Error("Annotation body heading is missing.");
  }
  const annotation = {
    schemaVersion: Number(metadata["siden-schema"]),
    id: requiredString(metadata, "id"),
    sourcePath: requiredString(metadata, "source"),
    sourceType: requiredString(metadata, "source-type"),
    status: requiredString(metadata, "status"),
    createdAt: requiredString(metadata, "created"),
    updatedAt: requiredString(metadata, "updated"),
    body: content.slice(heading.length).replace(/^\s*\n/, "").trimEnd(),
    anchor
  };
  assertAnnotation(annotation);
  return annotation;
}

// src/storage/annotation-store.ts
var DEFAULT_ANNOTATION_DIRECTORY = ".siden/annotations";
var DEFAULT_TRASH_DIRECTORY = ".siden/trash";
var AnnotationStore = class {
  constructor(app, directory = DEFAULT_ANNOTATION_DIRECTORY, onChange = () => void 0) {
    this.app = app;
    this.directory = directory;
    this.onChange = onChange;
  }
  byId = /* @__PURE__ */ new Map();
  idsBySource = /* @__PURE__ */ new Map();
  diagnostics = [];
  async load() {
    this.byId.clear();
    this.idsBySource.clear();
    this.diagnostics = [];
    await this.ensureDirectory();
    const listing = await this.app.vault.adapter.list(this.directory);
    for (const path of listing.files.filter((file) => file.endsWith(".md"))) {
      try {
        const annotation = parseAnnotation(
          await this.app.vault.adapter.read(path)
        );
        if (this.byId.has(annotation.id)) {
          this.diagnostics.push({
            path,
            message: `Duplicate annotation id ${annotation.id}; both files were preserved.`
          });
          continue;
        }
        this.index(annotation);
      } catch (error) {
        this.diagnostics.push({
          path,
          message: error instanceof Error ? error.message : String(error)
        });
      }
    }
    this.onChange();
  }
  all() {
    return [...this.byId.values()];
  }
  forSource(sourcePath) {
    const ids = this.idsBySource.get((0, import_obsidian4.normalizePath)(sourcePath));
    if (!ids) return [];
    return [...ids].map((id) => this.byId.get(id)).filter((value) => Boolean(value));
  }
  get(id) {
    return this.byId.get(id);
  }
  getDiagnostics() {
    return [...this.diagnostics];
  }
  async create(input) {
    const now = (/* @__PURE__ */ new Date()).toISOString();
    const annotation = {
      ...input,
      schemaVersion: ANNOTATION_SCHEMA_VERSION,
      id: input.id ?? crypto.randomUUID(),
      sourcePath: (0, import_obsidian4.normalizePath)(input.sourcePath),
      createdAt: input.createdAt ?? now,
      updatedAt: now
    };
    if (this.byId.has(annotation.id)) {
      throw new Error(`Annotation ${annotation.id} already exists.`);
    }
    await this.write(annotation);
    this.index(annotation);
    this.onChange();
    return annotation;
  }
  async update(id, changes) {
    const current = this.require(id);
    const updated = {
      ...current,
      ...changes,
      updatedAt: (/* @__PURE__ */ new Date()).toISOString()
    };
    await this.write(updated);
    this.index(updated);
    this.onChange();
    return updated;
  }
  resolve(id) {
    return this.setStatus(id, "resolved");
  }
  reopen(id) {
    return this.setStatus(id, "open");
  }
  async delete(id) {
    const annotation = this.require(id);
    await this.ensureDirectoryPath(DEFAULT_TRASH_DIRECTORY);
    const trashPath = (0, import_obsidian4.normalizePath)(
      `${DEFAULT_TRASH_DIRECTORY}/${annotation.id}-${Date.now()}.md`
    );
    await this.app.vault.adapter.rename(this.pathFor(annotation.id), trashPath);
    this.unindex(annotation);
    this.onChange();
  }
  async renameSource(oldPath, newPath) {
    const annotations = this.forSource(oldPath);
    for (const annotation of annotations) {
      this.unindex(annotation);
      const updated = {
        ...annotation,
        sourcePath: (0, import_obsidian4.normalizePath)(newPath),
        updatedAt: (/* @__PURE__ */ new Date()).toISOString()
      };
      await this.write(updated);
      this.index(updated);
    }
    if (annotations.length > 0) this.onChange();
  }
  async reconcileMarkdownSource(sourcePath, documentText) {
    for (const annotation of this.forSource(sourcePath)) {
      if (annotation.anchor.kind !== "markdown") continue;
      const anchor = annotation.anchor;
      const atStoredOffsets = documentText.slice(
        anchor.startOffset,
        anchor.endOffset
      );
      if (atStoredOffsets === anchor.quote.exact) continue;
      const candidates = [];
      let cursor = 0;
      while (cursor <= documentText.length) {
        const found = documentText.indexOf(anchor.quote.exact, cursor);
        if (found < 0) break;
        candidates.push(found);
        cursor = found + Math.max(1, anchor.quote.exact.length);
      }
      const contextual = candidates.filter((candidate) => {
        const prefix = anchor.quote.prefix ?? "";
        const suffix = anchor.quote.suffix ?? "";
        return (!prefix || documentText.slice(Math.max(0, candidate - prefix.length), candidate).endsWith(prefix)) && (!suffix || documentText.slice(
          candidate + anchor.quote.exact.length,
          candidate + anchor.quote.exact.length + suffix.length
        ).startsWith(suffix));
      });
      const resolved = contextual.length === 1 ? contextual[0] : candidates.length === 1 ? candidates[0] : null;
      if (resolved === null) {
        if (annotation.status !== "orphaned") {
          await this.update(annotation.id, { status: "orphaned" });
        }
        continue;
      }
      const endOffset = resolved + anchor.quote.exact.length;
      const beforeStart = documentText.slice(0, resolved);
      const beforeEnd = documentText.slice(0, endOffset);
      const startLine = beforeStart.split("\n").length - 1;
      const endLine = beforeEnd.split("\n").length - 1;
      const startCharacter = resolved - (beforeStart.lastIndexOf("\n") + 1);
      const endCharacter = endOffset - (beforeEnd.lastIndexOf("\n") + 1);
      await this.update(annotation.id, {
        status: annotation.status === "orphaned" ? "open" : annotation.status,
        anchor: {
          ...anchor,
          startOffset: resolved,
          endOffset,
          startLine,
          startCharacter,
          endLine,
          endCharacter
        }
      });
    }
  }
  setStatus(id, status) {
    return this.update(id, { status });
  }
  require(id) {
    const annotation = this.byId.get(id);
    if (!annotation) throw new Error(`Unknown annotation: ${id}`);
    return annotation;
  }
  index(annotation) {
    const existing = this.byId.get(annotation.id);
    if (existing) this.unindex(existing);
    this.byId.set(annotation.id, annotation);
    const ids = this.idsBySource.get(annotation.sourcePath) ?? /* @__PURE__ */ new Set();
    ids.add(annotation.id);
    this.idsBySource.set(annotation.sourcePath, ids);
  }
  unindex(annotation) {
    this.byId.delete(annotation.id);
    const ids = this.idsBySource.get(annotation.sourcePath);
    ids?.delete(annotation.id);
    if (ids?.size === 0) this.idsBySource.delete(annotation.sourcePath);
  }
  async write(annotation) {
    await this.ensureDirectory();
    await this.app.vault.adapter.write(
      this.pathFor(annotation.id),
      serializeAnnotation(annotation)
    );
  }
  pathFor(id) {
    return (0, import_obsidian4.normalizePath)(`${this.directory}/${id}.md`);
  }
  async ensureDirectory() {
    await this.ensureDirectoryPath(this.directory);
  }
  async ensureDirectoryPath(directory) {
    const segments = (0, import_obsidian4.normalizePath)(directory).split("/");
    let current = "";
    for (const segment of segments) {
      current = current ? `${current}/${segment}` : segment;
      if (!await this.app.vault.adapter.exists(current)) {
        await this.app.vault.adapter.mkdir(current);
      }
    }
  }
};

// src/ui/sidebar-view.ts
var import_obsidian6 = require("obsidian");

// src/ui/confirm-modal.ts
var import_obsidian5 = require("obsidian");
var ConfirmModal = class extends import_obsidian5.Modal {
  constructor(app, title, message, confirmLabel, onConfirm) {
    super(app);
    this.message = message;
    this.confirmLabel = confirmLabel;
    this.onConfirm = onConfirm;
    this.setTitle(title);
  }
  onOpen() {
    this.contentEl.createEl("p", { text: this.message });
    new import_obsidian5.Setting(this.contentEl).addButton(
      (button) => button.setButtonText("Cancel").onClick(() => this.close())
    ).addButton(
      (button) => button.setButtonText(this.confirmLabel).then((component) => component.buttonEl.addClass("mod-warning")).onClick(async () => {
        await this.onConfirm();
        this.close();
      })
    );
  }
};

// src/ui/sidebar-view.ts
var SIDEN_VIEW_TYPE = "siden-annotations";
var SidenSidebarView = class extends import_obsidian6.ItemView {
  constructor(leaf, plugin) {
    super(leaf);
    this.plugin = plugin;
  }
  viewScope = "current";
  status = "open";
  query = "";
  activeId = null;
  draft = null;
  getViewType() {
    return SIDEN_VIEW_TYPE;
  }
  getDisplayText() {
    return "Siden annotations";
  }
  getIcon() {
    return "message-square-text";
  }
  async onOpen() {
    this.render();
    this.plugin.refresh();
  }
  async onClose() {
    this.plugin.refresh();
  }
  refresh() {
    if (this.containerEl.isConnected) this.render();
  }
  setActiveAnnotation(id) {
    this.activeId = id;
    this.containerEl.querySelectorAll(".siden-card.is-active").forEach((element) => element.removeClass("is-active"));
    if (id) {
      const card = this.containerEl.querySelector(`[data-siden-id="${id}"]`);
      card?.addClass("is-active");
      card?.scrollIntoView({ block: "nearest" });
    }
  }
  beginCreate(input) {
    this.draft = { mode: "create", input, body: "" };
    this.render();
    this.focusDraft();
  }
  render() {
    const root = this.containerEl.children[1];
    root.empty();
    root.addClass("siden-sidebar");
    root.toggleClass(
      "siden-force-word-breaks",
      this.plugin.settings.forceLongWordBreaks
    );
    this.renderToolbar(root);
    if (this.draft) this.renderDraft(root);
    const list = root.createDiv({ cls: "siden-list" });
    const annotations = this.visibleAnnotations();
    if (annotations.length === 0) {
      list.createDiv({
        cls: "siden-empty",
        text: "No annotations match the current view."
      });
      return;
    }
    for (const annotation of annotations) this.renderCard(list, annotation);
  }
  renderDraft(root) {
    if (!this.draft) return;
    const draft = this.draft;
    const form = root.createDiv({ cls: "siden-draft" });
    form.createEl("label", {
      cls: "siden-draft-label",
      text: draft.mode === "create" ? "New annotation" : "Edit annotation"
    });
    const textarea = form.createEl("textarea", {
      cls: "siden-draft-textarea",
      attr: {
        "aria-label": "Annotation text",
        placeholder: "Write a Markdown comment\u2026"
      }
    });
    textarea.value = draft.body;
    textarea.addEventListener("input", () => {
      if (this.draft) this.draft.body = textarea.value;
    });
    textarea.addEventListener("keydown", (event) => {
      if ((event.metaKey || event.ctrlKey) && event.key === "Enter") {
        event.preventDefault();
        void this.saveDraft();
      } else if (event.key === "Escape") {
        event.preventDefault();
        this.cancelDraft();
      }
    });
    const actions = form.createDiv({ cls: "siden-draft-actions" });
    const cancel = actions.createEl("button", { text: "Cancel" });
    cancel.addEventListener("click", () => this.cancelDraft());
    const save = actions.createEl("button", {
      cls: "mod-cta",
      text: "Save"
    });
    save.addEventListener("click", () => void this.saveDraft());
  }
  async saveDraft() {
    const draft = this.draft;
    if (!draft?.body.trim()) return;
    let annotation;
    if (draft.mode === "create") {
      annotation = await this.plugin.store.create({
        ...draft.input,
        body: draft.body.trim()
      });
    } else {
      annotation = await this.plugin.store.update(draft.annotation.id, {
        body: draft.body.trim()
      });
    }
    this.draft = null;
    this.activeId = annotation.id;
    this.render();
    await this.plugin.activateAnnotation(annotation.id);
  }
  cancelDraft() {
    if (this.draft?.body.trim()) {
      new ConfirmModal(
        this.app,
        "Discard draft?",
        "Discard the unsaved annotation draft?",
        "Discard",
        () => {
          this.draft = null;
          this.render();
        }
      ).open();
      return;
    }
    this.draft = null;
    this.render();
  }
  focusDraft() {
    window.setTimeout(
      () => this.containerEl.querySelector(".siden-draft-textarea")?.focus()
    );
  }
  renderToolbar(root) {
    const toolbar = root.createDiv({ cls: "siden-toolbar" });
    const scopeButton = toolbar.createEl("button", {
      text: this.viewScope === "current" ? "Current file" : "Whole vault",
      attr: { "aria-label": "Toggle annotation scope" }
    });
    scopeButton.addEventListener("click", () => {
      this.viewScope = this.viewScope === "current" ? "vault" : "current";
      this.render();
    });
    const filter = toolbar.createEl("select", {
      attr: { "aria-label": "Filter annotation status" }
    });
    for (const [value, label] of [
      ["open", "Open"],
      ["resolved", "Resolved"],
      ["orphaned", "Orphaned"],
      ["all", "All"]
    ]) {
      filter.createEl("option", { value, text: label });
    }
    filter.value = this.status;
    filter.addEventListener("change", () => {
      this.status = filter.value;
      this.render();
    });
    const search = root.createEl("input", {
      cls: "siden-search",
      type: "search",
      placeholder: "Search annotations\u2026",
      attr: { "aria-label": "Search annotations" }
    });
    search.value = this.query;
    search.addEventListener("input", () => {
      this.query = search.value;
      this.render();
    });
  }
  visibleAnnotations() {
    const activePath = this.app.workspace.getActiveFile()?.path;
    let annotations = this.viewScope === "current" && activePath ? this.plugin.store.forSource(activePath) : this.plugin.store.all();
    if (this.status !== "all") {
      annotations = annotations.filter((item) => item.status === this.status);
    }
    const query = this.query.trim().toLocaleLowerCase();
    if (query) {
      annotations = annotations.filter((item) => {
        const quote = item.anchor.kind === "document" ? "" : item.anchor.quote.exact;
        return `${item.body}
${quote}
${item.sourcePath}`.toLocaleLowerCase().includes(query);
      });
    }
    return annotations.sort((a, b) => {
      if (a.sourcePath !== b.sourcePath) {
        return a.sourcePath.localeCompare(b.sourcePath);
      }
      const aPosition = a.anchor.kind === "markdown" ? a.anchor.startOffset : a.anchor.kind === "pdf" ? a.anchor.page : 0;
      const bPosition = b.anchor.kind === "markdown" ? b.anchor.startOffset : b.anchor.kind === "pdf" ? b.anchor.page : 0;
      return aPosition - bPosition;
    });
  }
  renderCard(parent, annotation) {
    const card = parent.createDiv({
      cls: `siden-card siden-status-${annotation.status}${annotation.id === this.activeId ? " is-active" : ""}`,
      attr: {
        "data-siden-id": annotation.id,
        tabindex: "0",
        role: "button",
        "aria-label": `Open annotation in ${annotation.sourcePath}`
      }
    });
    const header = card.createDiv({ cls: "siden-card-header" });
    header.createSpan({
      cls: "siden-card-source",
      text: annotation.sourcePath.split("/").pop() ?? annotation.sourcePath
    });
    header.createSpan({
      cls: "siden-card-status",
      text: annotation.status
    });
    const menuButton = header.createEl("button", {
      cls: "clickable-icon",
      attr: { "aria-label": "Annotation actions" }
    });
    (0, import_obsidian6.setIcon)(menuButton, "ellipsis");
    menuButton.addEventListener("click", (event) => {
      event.stopPropagation();
      this.openMenu(event, annotation);
    });
    if (annotation.anchor.kind !== "document") {
      card.createEl("blockquote", {
        cls: "siden-card-quote",
        text: annotation.anchor.quote.exact
      });
    }
    const body = card.createDiv({ cls: "siden-card-body markdown-rendered" });
    void import_obsidian6.MarkdownRenderer.render(
      this.app,
      annotation.body,
      body,
      annotation.sourcePath,
      this
    );
    const activate = () => void this.plugin.navigateToAnnotation(annotation);
    card.addEventListener("click", activate);
    card.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        activate();
      }
    });
  }
  openMenu(event, annotation) {
    const menu = new import_obsidian6.Menu();
    menu.addItem(
      (item) => item.setTitle("Edit").setIcon("pencil").onClick(() => {
        this.draft = { mode: "edit", annotation, body: annotation.body };
        this.render();
        this.focusDraft();
      })
    );
    menu.addItem(
      (item) => item.setTitle(annotation.status === "resolved" ? "Reopen" : "Resolve").setIcon(annotation.status === "resolved" ? "rotate-ccw" : "check").onClick(async () => {
        if (annotation.status === "resolved") {
          await this.plugin.store.reopen(annotation.id);
        } else {
          await this.plugin.store.resolve(annotation.id);
        }
      })
    );
    menu.addSeparator();
    menu.addItem(
      (item) => item.setTitle("Delete").setIcon("trash-2").setWarning(true).onClick(() => {
        new ConfirmModal(
          this.app,
          "Delete annotation?",
          "The annotation will be moved to Siden's hidden trash folder.",
          "Delete",
          async () => {
            await this.plugin.store.delete(annotation.id);
            new import_obsidian6.Notice("Annotation deleted.");
          }
        ).open();
      })
    );
    menu.showAtMouseEvent(event);
  }
};

// src/main.ts
var SidenPlugin = class extends import_obsidian7.Plugin {
  store;
  settings = DEFAULT_SETTINGS;
  editorRevision = 0;
  pdfAdapter;
  async onload() {
    const savedSettings = await this.loadData();
    this.settings = {
      ...DEFAULT_SETTINGS,
      ...savedSettings && typeof savedSettings === "object" ? savedSettings : {}
    };
    this.applyCssSettings();
    this.store = new AnnotationStore(this.app, void 0, () => this.refresh());
    await this.store.load();
    this.pdfAdapter = new PdfAdapter(this);
    this.pdfAdapter.start();
    this.registerView(
      SIDEN_VIEW_TYPE,
      (leaf) => new SidenSidebarView(leaf, this)
    );
    this.registerEditorExtension(createMarkdownExtension(this));
    this.registerMarkdownPostProcessor(
      (element, context) => processReadingView(element, context, this)
    );
    this.addSettingTab(new SidenSettingTab(this.app, this));
    this.addRibbonIcon(
      "message-square-text",
      "Open Siden annotations",
      () => void this.openSidebar()
    );
    this.addCommand({
      id: "open-annotations",
      name: "Open annotations",
      callback: () => void this.openSidebar()
    });
    this.addCommand({
      id: "add-markdown-annotation",
      name: "Add annotation to selection",
      editorCheckCallback: (checking, editor, view) => {
        if (!editor.somethingSelected() || !(view instanceof import_obsidian7.MarkdownView) || !view.file) {
          return false;
        }
        if (!checking) this.beginMarkdownAnnotation(editor, view);
        return true;
      }
    });
    this.addCommand({
      id: "add-note-annotation",
      name: "Add annotation to current document",
      callback: () => this.beginDocumentAnnotation()
    });
    this.addCommand({
      id: "add-pdf-annotation",
      name: "Add annotation to PDF selection",
      checkCallback: (checking) => {
        const captured = this.pdfAdapter.captureSelection();
        if (!captured) return false;
        if (!checking) this.beginPdfAnnotation(captured);
        return true;
      }
    });
    this.addCommand({
      id: "export-annotations",
      name: "Export all annotations to Markdown",
      callback: () => void this.exportAnnotations()
    });
    this.registerEvent(
      this.app.workspace.on("editor-menu", (menu, editor, view) => {
        if (!editor.somethingSelected() || !(view instanceof import_obsidian7.MarkdownView) || !view.file) {
          return;
        }
        menu.addItem(
          (item) => item.setTitle("Add Siden annotation").setIcon("message-square-plus").onClick(() => this.beginMarkdownAnnotation(editor, view))
        );
      })
    );
    const pdfContextHandler = (event) => this.addPdfContextAction(event);
    document.addEventListener("contextmenu", pdfContextHandler, true);
    this.register(
      () => document.removeEventListener("contextmenu", pdfContextHandler, true)
    );
    this.registerEvent(
      this.app.vault.on("rename", async (file, oldPath) => {
        if (!(file instanceof import_obsidian7.TFile)) return;
        if (file.extension !== "md" && file.extension !== "pdf") return;
        await this.store.renameSource(oldPath, file.path);
      })
    );
    this.registerEvent(
      this.app.workspace.on("active-leaf-change", () => this.refresh())
    );
    this.registerEvent(
      this.app.workspace.on("file-open", (file) => {
        if (file?.extension === "md") void this.reconcileFile(file);
      })
    );
    this.registerEvent(
      this.app.vault.on("modify", (file) => {
        if (file instanceof import_obsidian7.TFile && file.extension === "md") {
          void this.reconcileFile(file);
        }
      })
    );
    const diagnostics = this.store.getDiagnostics();
    if (diagnostics.length > 0) {
      new import_obsidian7.Notice(
        `Siden skipped ${diagnostics.length} invalid annotation file${diagnostics.length === 1 ? "" : "s"}.`
      );
      console.warn("Siden annotation diagnostics", diagnostics);
    }
  }
  onunload() {
    document.body.style.removeProperty("--siden-margin-width");
    document.body.style.removeProperty("--siden-highlight-color");
    document.body.style.removeProperty("--siden-highlight-opacity");
    delete document.body.dataset.sidenForceWordBreaks;
  }
  async updateSettings(changes) {
    this.settings = { ...this.settings, ...changes };
    await this.saveData(this.settings);
    this.applyCssSettings();
    this.refresh();
  }
  async openSidebar() {
    let leaf = this.app.workspace.getLeavesOfType(SIDEN_VIEW_TYPE)[0];
    if (!leaf) {
      leaf = this.app.workspace.getRightLeaf(false);
      await leaf?.setViewState({ type: SIDEN_VIEW_TYPE, active: true });
    }
    if (!leaf) return null;
    await this.app.workspace.revealLeaf(leaf);
    this.refresh();
    return leaf.view instanceof SidenSidebarView ? leaf.view : null;
  }
  areMarginsSuppressed() {
    return this.app.workspace.getLeavesOfType(SIDEN_VIEW_TYPE).some((leaf) => {
      const element = leaf.view.containerEl;
      return element.isConnected && element.getClientRects().length > 0;
    });
  }
  async activateAnnotation(id) {
    const annotation = this.store.get(id);
    if (!annotation) return;
    const sidebar = await this.openSidebar();
    sidebar?.setActiveAnnotation(id);
    this.pdfAdapter.renderVisibleHighlights(id);
  }
  async navigateToAnnotation(annotation) {
    await this.activateAnnotation(annotation.id);
    if (annotation.sourceType === "pdf") {
      await this.pdfAdapter.navigate(annotation);
      return;
    }
    const file = this.app.vault.getAbstractFileByPath(annotation.sourcePath);
    if (!(file instanceof import_obsidian7.TFile)) {
      new import_obsidian7.Notice(`Source note not found: ${annotation.sourcePath}`);
      return;
    }
    const leaf = this.app.workspace.getLeaf(false);
    await leaf.openFile(file);
    const view = leaf.view;
    if (view instanceof import_obsidian7.MarkdownView && annotation.anchor.kind === "markdown") {
      view.editor.setSelection(
        view.editor.offsetToPos(annotation.anchor.startOffset),
        view.editor.offsetToPos(annotation.anchor.endOffset)
      );
      view.editor.scrollIntoView(
        {
          from: view.editor.offsetToPos(annotation.anchor.startOffset),
          to: view.editor.offsetToPos(annotation.anchor.endOffset)
        },
        true
      );
    }
  }
  refresh() {
    this.editorRevision += 1;
    for (const leaf of this.app.workspace.getLeavesOfType(SIDEN_VIEW_TYPE)) {
      if (leaf.view instanceof SidenSidebarView) leaf.view.refresh();
    }
    this.app.workspace.iterateAllLeaves((leaf) => {
      if (!(leaf.view instanceof import_obsidian7.MarkdownView)) return;
      const cm = leaf.view.editor.cm;
      cm?.dispatch({});
    });
    this.pdfAdapter?.renderVisibleHighlights();
    refreshReadingMargins(this);
  }
  beginMarkdownAnnotation(editor, view) {
    if (!view.file) return;
    const from = editor.getCursor("from");
    const to = editor.getCursor("to");
    const exact = editor.getSelection();
    if (!exact.trim()) return;
    const startOffset = editor.posToOffset(from);
    const endOffset = editor.posToOffset(to);
    const documentText = editor.getValue();
    const anchor = {
      kind: "markdown",
      startOffset,
      endOffset,
      startLine: from.line,
      startCharacter: from.ch,
      endLine: to.line,
      endCharacter: to.ch,
      quote: {
        exact,
        prefix: documentText.slice(Math.max(0, startOffset - 64), startOffset),
        suffix: documentText.slice(endOffset, endOffset + 64)
      },
      quoteHash: this.hash(exact)
    };
    void this.beginSidebarDraft({
      sourcePath: view.file.path,
      sourceType: "markdown",
      status: "open",
      body: "",
      anchor
    });
  }
  beginDocumentAnnotation() {
    const file = this.app.workspace.getActiveFile();
    if (!file || file.extension !== "md" && file.extension !== "pdf") {
      new import_obsidian7.Notice("Open a Markdown or PDF file first.");
      return;
    }
    void this.beginSidebarDraft({
      sourcePath: file.path,
      sourceType: file.extension === "pdf" ? "pdf" : "markdown",
      status: "open",
      body: "",
      anchor: { kind: "document" }
    });
  }
  beginPdfAnnotation(captured) {
    if (!captured) return;
    void this.beginSidebarDraft({
      sourcePath: captured.sourcePath,
      sourceType: "pdf",
      status: "open",
      body: "",
      anchor: captured.anchor
    });
  }
  addPdfContextAction(event) {
    if (!this.pdfAdapter.isPdfContext(event.target)) return;
    const captured = this.pdfAdapter.captureSelection();
    if (!captured) return;
    event.preventDefault();
    event.stopImmediatePropagation();
    const menu = new import_obsidian7.Menu();
    menu.addItem(
      (item) => item.setTitle("Copy selected text").setIcon("copy").onClick(() => void navigator.clipboard.writeText(captured.anchor.quote.exact))
    );
    menu.addItem(
      (item) => item.setTitle("Add Siden annotation").setIcon("message-square-plus").onClick(() => this.beginPdfAnnotation(captured))
    );
    menu.showAtMouseEvent(event);
  }
  async exportAnnotations() {
    const lines = [
      "# Siden annotation export",
      "",
      `Generated ${(/* @__PURE__ */ new Date()).toISOString()}`,
      ""
    ];
    for (const annotation of this.store.all()) {
      lines.push(
        `## ${annotation.sourcePath}`,
        "",
        `- Status: ${annotation.status}`,
        `- Type: ${annotation.sourceType}`,
        `- ID: \`${annotation.id}\``,
        ""
      );
      if (annotation.anchor.kind !== "document") {
        lines.push("> " + annotation.anchor.quote.exact.replaceAll("\n", "\n> "), "");
      }
      lines.push(annotation.body, "", "---", "");
    }
    const directory = ".siden/exports";
    if (!await this.app.vault.adapter.exists(directory)) {
      await this.app.vault.adapter.mkdir(directory);
    }
    const path = (0, import_obsidian7.normalizePath)(
      `${directory}/annotations-${(/* @__PURE__ */ new Date()).toISOString().replaceAll(/[:.]/g, "-")}.md`
    );
    await this.app.vault.adapter.write(path, lines.join("\n"));
    new import_obsidian7.Notice(`Annotations exported to ${path}`);
  }
  async beginSidebarDraft(input) {
    const sidebar = await this.openSidebar();
    if (!sidebar) {
      new import_obsidian7.Notice("Siden could not open its annotation sidebar.");
      return;
    }
    sidebar.beginCreate(input);
  }
  async reconcileFile(file) {
    if (file.path.startsWith(".siden/")) return;
    await this.store.reconcileMarkdownSource(
      file.path,
      await this.app.vault.cachedRead(file)
    );
  }
  applyCssSettings() {
    document.body.style.setProperty(
      "--siden-margin-width",
      `${this.settings.marginWidth}px`
    );
    document.body.style.setProperty(
      "--siden-highlight-color",
      this.settings.highlightColor
    );
    document.body.style.setProperty(
      "--siden-highlight-opacity",
      String(this.settings.highlightOpacity)
    );
    document.body.dataset.sidenMarginSide = this.settings.marginSide;
    document.body.dataset.sidenNarrowThreshold = String(
      this.settings.narrowPaneThreshold
    );
    document.body.dataset.sidenForceWordBreaks = String(
      this.settings.forceLongWordBreaks
    );
  }
  hash(value) {
    let hash = 2166136261;
    for (let index = 0; index < value.length; index += 1) {
      hash ^= value.charCodeAt(index);
      hash = Math.imul(hash, 16777619);
    }
    return (hash >>> 0).toString(16).padStart(8, "0");
  }
};

/* nosourcemap */