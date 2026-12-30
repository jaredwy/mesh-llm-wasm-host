// jupyter-mesh console page: discover mesh Jupyter workers, manage kernels,
// and run interactive code cells directly inside the mesh-llm web console.
//
// Plain browser ES module (no bundler required); mesh-llm loads it and calls
// registerMeshPluginUi(host). Every action goes through the plugin's own MCP
// tools (`list_nodes`, `list_kernels`, `start_kernel`, `execute_cell`,
// `interrupt_kernel`, `stop_kernel`, `get_request`) via `host.network.json`.

const REFRESH_MS = 4000;
const POLL_MS = 150;
const CELLS_STORAGE_KEY = "jupyter-mesh.notebook-cells.v1";

const DEFAULT_CELLS = [
  "import platform, sys\nprint(f'Python {sys.version.split()[0]} on {platform.machine()} ({platform.system()})')\nsum(i * i for i in range(1, 101))",
];

export async function registerMeshPluginUi(_host) {
  return { pages: { notebook: mountNotebookPage } };
}

async function callTool(host, tool, input = {}) {
  return host.network.json(`tools/${tool}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(input),
  });
}

// Handles both synchronous local tool replies and asynchronous remote mesh
// replies (`{ status: "pending", request_id }`) transparently.
async function callToolAndWait(host, tool, input = {}, onPending) {
  const initial = await callTool(host, tool, input);
  if (!initial || initial.status !== "pending" || !initial.request_id) {
    return initial;
  }
  onPending?.(initial);
  const reqId = initial.request_id;
  for (let i = 0; i < 2000; i += 1) {
    await new Promise((r) => setTimeout(r, POLL_MS));
    const poll = await callTool(host, "get_request", { request_id: reqId });
    if (poll.status === "pending") continue;
    if (poll.status === "completed") return poll.result ?? poll;
    throw new Error(poll.error || `Remote request ${poll.status}`);
  }
  throw new Error(`Timed out waiting for remote request ${reqId}`);
}

function el(tag, text, style = {}) {
  const node = document.createElement(tag);
  if (text !== undefined && text !== null) node.textContent = String(text);
  Object.assign(node.style, style);
  return node;
}

function shortId(id) {
  if (!id || id === "local") return "this machine";
  return id.length > 14 ? `${id.slice(0, 12)}…` : id;
}

function stripAnsi(text) {
  // Remove standard ANSI CSI color escapes from Python tracebacks.
  return String(text ?? "").replace(/\x1b\[[0-9;]*[A-Za-z]/g, "");
}

function isSafeBase64(s) {
  return typeof s === "string" && /^[A-Za-z0-9+/=\r\n]+$/.test(s);
}

function loadSavedCells() {
  try {
    const raw = JSON.parse(localStorage.getItem(CELLS_STORAGE_KEY) || "null");
    if (Array.isArray(raw) && raw.length > 0 && raw.every((c) => typeof c === "string")) {
      return raw;
    }
  } catch {
    // ignore
  }
  return [...DEFAULT_CELLS];
}

function saveCells(cells) {
  try {
    localStorage.setItem(
      CELLS_STORAGE_KEY,
      JSON.stringify(cells.map((c) => c.code)),
    );
  } catch {
    // ignore
  }
}

function mountNotebookPage({ element, host, page }) {
  const t = host.appearance.tokens;
  const mono = "ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace";

  const panel = {
    background: t.panelStrong,
    border: `1px solid ${t.border}`,
    borderRadius: t.radiusLarge,
    display: "grid",
    gap: "12px",
    padding: "16px",
  };
  const buttonStyle = {
    background: t.panel,
    border: `1px solid ${t.border}`,
    borderRadius: t.radius,
    color: t.foreground,
    cursor: "pointer",
    font: "inherit",
    fontSize: "0.85rem",
    padding: "5px 12px",
  };
  const primaryButton = {
    ...buttonStyle,
    background: t.good,
    borderColor: t.good,
    color: "white",
    fontWeight: "600",
  };
  const inputStyle = {
    background: t.panel,
    border: `1px solid ${t.border}`,
    borderRadius: t.radius,
    color: t.foreground,
    font: "inherit",
    fontSize: "0.85rem",
    padding: "5px 8px",
  };
  const tableCell = {
    borderBottom: `1px solid ${t.borderSoft}`,
    padding: "6px 10px",
    textAlign: "left",
    verticalAlign: "middle",
  };

  Object.assign(element.style, {
    display: "grid",
    gap: "16px",
    maxWidth: "1060px",
    padding: "4px",
    color: t.foreground,
  });

  const heading = el("h2", page.label || "Jupyter", {
    fontSize: "1.25rem",
    fontWeight: "650",
    margin: "0",
  });
  const subtitle = el(
    "p",
    "Run Jupyter cells locally or across mesh peers. Press Shift+Enter (or Cmd+Enter) inside any cell to execute.",
    { margin: "0", opacity: "0.8", fontSize: "0.9rem" },
  );
  const bannerError = el("p", "", { color: t.bad, margin: "0", fontSize: "0.875rem" });

  const kernelSection = el("section", undefined, panel);
  const notebookSection = el("section", undefined, panel);
  const nodesSection = el("section", undefined, panel);

  element.replaceChildren(
    heading,
    subtitle,
    bannerError,
    notebookSection,
    kernelSection,
    nodesSection,
  );

  // Page state
  let stopped = false;
  let refreshTimer = null;
  let latestNodes = null;
  let latestKernels = [];
  let selectedKernel = null; // { peer_id, id, name }
  let nextCellSeq = 1;
  const cells = loadSavedCells().map((code) => ({
    uid: nextCellSeq++,
    code,
    running: false,
    elapsedMs: null,
    statusText: "",
    result: null,
    errorText: null,
  }));

  // --- Kernel picker / start bar ---
  const nodeSelect = el("select", undefined, inputStyle);
  const specSelect = el("select", undefined, inputStyle);
  const startKernelBtn = el("button", "Start kernel", primaryButton);
  const refreshBtn = el("button", "Refresh", buttonStyle);
  const activeBadge = el("span", "No kernel selected (Run will auto-start python3)", {
    fontFamily: mono,
    fontSize: "0.8rem",
    opacity: "0.85",
  });

  const kernelToolbar = el("div", undefined, {
    display: "flex",
    flexWrap: "wrap",
    gap: "8px",
    alignItems: "center",
    justifyContent: "space-between",
  });
  const startControls = el("div", undefined, {
    display: "flex",
    flexWrap: "wrap",
    gap: "8px",
    alignItems: "center",
  });
  startControls.append(
    el("span", "Target:", { fontSize: "0.8rem", opacity: "0.8" }),
    nodeSelect,
    el("span", "Kernel:", { fontSize: "0.8rem", opacity: "0.8" }),
    specSelect,
    startKernelBtn,
    refreshBtn,
  );
  kernelToolbar.append(
    el("h3", "Kernels", { fontSize: "0.95rem", margin: "0" }),
    startControls,
  );
  const kernelsTableHost = el("div");
  kernelSection.replaceChildren(kernelToolbar, kernelsTableHost);

  // --- Notebook header + cell list ---
  const addCellBtn = el("button", "+ Add cell", buttonStyle);
  const runAllBtn = el("button", "Run all", primaryButton);
  const clearOutputsBtn = el("button", "Clear outputs", buttonStyle);
  const notebookHeader = el("div", undefined, {
    display: "flex",
    flexWrap: "wrap",
    gap: "8px",
    alignItems: "center",
    justifyContent: "space-between",
  });
  const notebookActions = el("div", undefined, { display: "flex", gap: "8px", alignItems: "center" });
  notebookActions.append(addCellBtn, runAllBtn, clearOutputsBtn);
  const notebookTitleWrap = el("div", undefined, { display: "grid", gap: "2px" });
  notebookTitleWrap.append(
    el("h3", "Cells", { fontSize: "0.95rem", margin: "0" }),
    activeBadge,
  );
  notebookHeader.append(notebookTitleWrap, notebookActions);

  const cellsHost = el("div", undefined, { display: "grid", gap: "12px" });
  notebookSection.replaceChildren(notebookHeader, cellsHost);

  function updateActiveBadge() {
    if (!selectedKernel) {
      activeBadge.textContent = "No kernel selected (Run will auto-start python3)";
      activeBadge.style.color = t.foreground;
    } else {
      activeBadge.textContent = `Active: ${selectedKernel.name} · ${shortId(selectedKernel.id)} @ ${shortId(selectedKernel.peer_id)}`;
      activeBadge.style.color = t.good;
    }
  }

  async function ensureKernel() {
    if (selectedKernel) return selectedKernel;
    if (latestKernels.length > 0) {
      const first = latestKernels[0];
      selectedKernel = { peer_id: first.peer_id, id: first.kernel.id, name: first.kernel.name };
      updateActiveBadge();
      renderKernelsTable();
      return selectedKernel;
    }
    const spec = specSelect.value || "python3";
    const peer = nodeSelect.value || undefined;
    const args = { kernel_name: spec };
    if (peer) args.peer_id = peer;
    const reply = await callToolAndWait(host, "start_kernel", args);
    const k = reply?.kernel;
    if (!k?.id) throw new Error("start_kernel did not return a kernel id");
    const peerId = reply.peer_id || peer || latestNodes?.this_node?.peer_id || "local";
    selectedKernel = { peer_id: peerId, id: k.id, name: k.name || spec };
    updateActiveBadge();
    await refresh(false);
    return selectedKernel;
  }

  async function runCell(cellObj) {
    if (cellObj.running) return;
    cellObj.running = true;
    cellObj.errorText = null;
    cellObj.statusText = "Running…";
    renderCells();

    const startedAt = performance.now();
    try {
      const kernel = await ensureKernel();
      const args = {
        kernel_id: kernel.id,
        code: cellObj.code,
        timeout_ms: 60000,
      };
      if (kernel.peer_id && kernel.peer_id !== "local") {
        args.peer_id = kernel.peer_id;
      }
      const res = await callToolAndWait(host, "execute_cell", args, (pending) => {
        cellObj.statusText = `Dispatched to ${shortId(pending.peer_id)}…`;
        renderCells();
      });
      cellObj.elapsedMs = Math.round(performance.now() - startedAt);
      cellObj.result = res;
      cellObj.statusText = "";
    } catch (e) {
      cellObj.elapsedMs = Math.round(performance.now() - startedAt);
      cellObj.errorText = String(e);
      cellObj.statusText = "";
    } finally {
      cellObj.running = false;
      renderCells();
    }
  }

  function renderOutput(cellObj) {
    const out = el("div", undefined, { display: "grid", gap: "8px" });

    if (cellObj.errorText) {
      out.append(
        el("pre", cellObj.errorText, {
          margin: "0",
          padding: "10px",
          borderRadius: t.radius,
          border: `1px solid ${t.bad}`,
          color: t.bad,
          fontFamily: mono,
          fontSize: "0.82rem",
          whiteSpace: "pre-wrap",
          overflowX: "auto",
        }),
      );
      return out;
    }

    const r = cellObj.result;
    if (!r) return null;

    if (r.stdout) {
      out.append(
        el("pre", r.stdout, {
          margin: "0",
          padding: "10px",
          borderRadius: t.radius,
          background: t.panel,
          border: `1px solid ${t.borderSoft}`,
          fontFamily: mono,
          fontSize: "0.82rem",
          whiteSpace: "pre-wrap",
          overflowX: "auto",
        }),
      );
    }

    if (r.stderr) {
      out.append(
        el("pre", r.stderr, {
          margin: "0",
          padding: "10px",
          borderRadius: t.radius,
          background: t.panel,
          border: `1px solid ${t.bad}`,
          color: t.bad,
          fontFamily: mono,
          fontSize: "0.82rem",
          whiteSpace: "pre-wrap",
          overflowX: "auto",
        }),
      );
    }

    for (const item of r.outputs || []) {
      const data = item?.data || {};
      if (typeof data["image/png"] === "string" && isSafeBase64(data["image/png"])) {
        const img = document.createElement("img");
        img.src = `data:image/png;base64,${data["image/png"].replace(/\s+/g, "")}`;
        img.alt = "Cell PNG output";
        Object.assign(img.style, {
          maxWidth: "100%",
          borderRadius: t.radius,
          border: `1px solid ${t.borderSoft}`,
          background: "white",
        });
        out.append(img);
      } else if (typeof data["image/jpeg"] === "string" && isSafeBase64(data["image/jpeg"])) {
        const img = document.createElement("img");
        img.src = `data:image/jpeg;base64,${data["image/jpeg"].replace(/\s+/g, "")}`;
        img.alt = "Cell JPEG output";
        Object.assign(img.style, {
          maxWidth: "100%",
          borderRadius: t.radius,
          border: `1px solid ${t.borderSoft}`,
        });
        out.append(img);
      } else if (typeof data["text/plain"] === "string") {
        const label =
          item.type === "execute_result" && r.execution_count != null
            ? `Out[${r.execution_count}]: `
            : "";
        out.append(
          el("pre", `${label}${data["text/plain"]}`, {
            margin: "0",
            padding: "10px",
            borderRadius: t.radius,
            background: t.panel,
            border: `1px solid ${t.border}`,
            fontFamily: mono,
            fontSize: "0.82rem",
            whiteSpace: "pre-wrap",
            overflowX: "auto",
          }),
        );
      }
    }

    if (r.error) {
      const lines = [
        `${r.error.ename || "Error"}: ${r.error.evalue || ""}`,
        ...(r.error.traceback || []).map(stripAnsi),
      ];
      out.append(
        el("pre", lines.join("\n"), {
          margin: "0",
          padding: "10px",
          borderRadius: t.radius,
          background: t.panel,
          border: `1px solid ${t.bad}`,
          color: t.bad,
          fontFamily: mono,
          fontSize: "0.82rem",
          whiteSpace: "pre-wrap",
          overflowX: "auto",
        }),
      );
    }

    if (!out.childElementCount) {
      out.append(
        el("span", "(no output)", {
          fontFamily: mono,
          fontSize: "0.8rem",
          opacity: "0.65",
        }),
      );
    }
    return out;
  }

  function renderCells() {
    const cards = cells.map((cellObj, idx) => {
      const card = el("div", undefined, {
        border: `1px solid ${t.border}`,
        borderRadius: t.radius,
        background: t.panel,
        padding: "10px",
        display: "grid",
        gap: "8px",
      });

      const bar = el("div", undefined, {
        display: "flex",
        justifyContent: "space-between",
        alignItems: "center",
        gap: "8px",
      });

      const execTag = cellObj.running
        ? "[*]"
        : cellObj.result?.execution_count != null
          ? `[${cellObj.result.execution_count}]`
          : `[ ]`;
      const metaParts = [`Cell ${idx + 1} ${execTag}`];
      if (cellObj.statusText) metaParts.push(cellObj.statusText);
      else if (cellObj.elapsedMs !== null) {
        const peerTag = cellObj.result?.peer_id ? ` on ${shortId(cellObj.result.peer_id)}` : "";
        metaParts.push(`${cellObj.elapsedMs} ms${peerTag}`);
      }
      const meta = el("span", metaParts.join(" · "), {
        fontFamily: mono,
        fontSize: "0.78rem",
        opacity: "0.8",
      });

      const btns = el("div", undefined, { display: "flex", gap: "6px" });
      const runBtn = el("button", cellObj.running ? "Running…" : "Run", primaryButton);
      runBtn.disabled = cellObj.running;
      runBtn.addEventListener("click", () => runCell(cellObj));

      const delBtn = el("button", "Delete", buttonStyle);
      delBtn.disabled = cells.length <= 1 || cellObj.running;
      delBtn.addEventListener("click", () => {
        const pos = cells.indexOf(cellObj);
        if (pos >= 0 && cells.length > 1) {
          cells.splice(pos, 1);
          saveCells(cells);
          renderCells();
        }
      });

      btns.append(runBtn, delBtn);
      bar.append(meta, btns);

      const editor = document.createElement("textarea");
      editor.value = cellObj.code;
      editor.rows = Math.max(3, Math.min(18, cellObj.code.split("\n").length + 1));
      editor.spellcheck = false;
      Object.assign(editor.style, {
        width: "100%",
        boxSizing: "border-box",
        background: t.panelStrong,
        color: t.foreground,
        border: `1px solid ${t.borderSoft}`,
        borderRadius: t.radius,
        fontFamily: mono,
        fontSize: "0.85rem",
        lineHeight: "1.45",
        padding: "8px 10px",
        resize: "vertical",
      });
      editor.addEventListener("input", () => {
        cellObj.code = editor.value;
        saveCells(cells);
      });
      editor.addEventListener("keydown", (ev) => {
        if ((ev.shiftKey || ev.metaKey || ev.ctrlKey) && ev.key === "Enter") {
          ev.preventDefault();
          runCell(cellObj);
        }
      });

      card.append(bar, editor);
      const outputNode = renderOutput(cellObj);
      if (outputNode) card.append(outputNode);
      return card;
    });

    cellsHost.replaceChildren(...cards);
  }

  addCellBtn.addEventListener("click", () => {
    cells.push({
      uid: nextCellSeq++,
      code: "",
      running: false,
      elapsedMs: null,
      statusText: "",
      result: null,
      errorText: null,
    });
    saveCells(cells);
    renderCells();
  });

  runAllBtn.addEventListener("click", async () => {
    runAllBtn.disabled = true;
    try {
      for (const c of cells) {
        if (stopped) break;
        await runCell(c);
      }
    } finally {
      runAllBtn.disabled = false;
    }
  });

  clearOutputsBtn.addEventListener("click", () => {
    for (const c of cells) {
      c.result = null;
      c.errorText = null;
      c.elapsedMs = null;
    }
    renderCells();
  });

  startKernelBtn.addEventListener("click", async () => {
    startKernelBtn.disabled = true;
    try {
      const args = { kernel_name: specSelect.value || "python3" };
      if (nodeSelect.value) args.peer_id = nodeSelect.value;
      const reply = await callToolAndWait(host, "start_kernel", args);
      const k = reply?.kernel;
      if (k?.id) {
        const peerId = reply.peer_id || args.peer_id || latestNodes?.this_node?.peer_id || "local";
        selectedKernel = { peer_id: peerId, id: k.id, name: k.name || args.kernel_name };
        updateActiveBadge();
        host.notifications.show({
          title: `Started ${selectedKernel.name} on ${shortId(peerId)}`,
          tone: "success",
        });
      }
      await refresh(false);
    } catch (e) {
      host.notifications.show({
        title: "Could not start kernel",
        description: String(e),
        tone: "error",
      });
    } finally {
      startKernelBtn.disabled = false;
    }
  });

  refreshBtn.addEventListener("click", () => refresh(true));

  function makeTable(headers, rows) {
    const tbl = el("table", undefined, {
      borderCollapse: "collapse",
      width: "100%",
      fontSize: "0.85rem",
    });
    const head = el("tr");
    for (const h of headers) head.append(el("th", h, { ...tableCell, fontWeight: "600" }));
    tbl.append(head);
    for (const row of rows) {
      const tr = el("tr");
      for (const value of row) {
        const td = el("td", undefined, tableCell);
        if (value instanceof Node) td.append(value);
        else td.textContent = value ?? "";
        tr.append(td);
      }
      tbl.append(tr);
    }
    return tbl;
  }

  function updateDropdowns(nodesData) {
    const prevNode = nodeSelect.value;
    const prevSpec = specSelect.value;

    const nodeOptions = [["", "Auto (local or best peer)"]];
    const specs = new Set(["python3"]);
    const local = nodesData?.this_node;
    if (local?.jupyter_reachable) {
      nodeOptions.push(["local", `this machine (${local.os}/${local.arch})`]);
      for (const s of local.kernelspecs || []) specs.add(s);
    }
    for (const [peerId, info] of Object.entries(nodesData?.peers || {})) {
      if (info.usable) {
        nodeOptions.push([peerId, `${shortId(peerId)} (${info.summary?.os || "?"})`]);
        for (const s of info.summary?.kernelspecs || []) specs.add(s);
      }
    }

    nodeSelect.replaceChildren(
      ...nodeOptions.map(([val, label]) => {
        const opt = document.createElement("option");
        opt.value = val;
        opt.textContent = label;
        return opt;
      }),
    );
    if (nodeOptions.some(([v]) => v === prevNode)) nodeSelect.value = prevNode;

    const sortedSpecs = [...specs].sort();
    specSelect.replaceChildren(
      ...sortedSpecs.map((s) => {
        const opt = document.createElement("option");
        opt.value = s;
        opt.textContent = s;
        return opt;
      }),
    );
    if (sortedSpecs.includes(prevSpec)) specSelect.value = prevSpec;
  }

  function renderKernelsTable() {
    if (selectedKernel) {
      const stillAlive = latestKernels.some((k) => k.kernel?.id === selectedKernel.id);
      if (!stillAlive) {
        selectedKernel = null;
        updateActiveBadge();
      }
    }
    if (!selectedKernel && latestKernels.length > 0) {
      const first = latestKernels[0];
      selectedKernel = { peer_id: first.peer_id, id: first.kernel.id, name: first.kernel.name };
      updateActiveBadge();
    }

    if (latestKernels.length === 0) {
      kernelsTableHost.replaceChildren(
        el("p", "No running kernels yet. Click Start kernel or Run on any cell.", {
          margin: "0",
          opacity: "0.75",
          fontSize: "0.85rem",
        }),
      );
      return;
    }

    const rows = latestKernels.map((entry) => {
      const k = entry.kernel;
      const isSelected = selectedKernel?.id === k.id;
      const actions = el("div", undefined, { display: "flex", gap: "6px" });

      const selBtn = el("button", isSelected ? "Active" : "Use", isSelected ? primaryButton : buttonStyle);
      selBtn.disabled = isSelected;
      selBtn.addEventListener("click", () => {
        selectedKernel = { peer_id: entry.peer_id, id: k.id, name: k.name };
        updateActiveBadge();
        renderKernelsTable();
      });

      const intBtn = el("button", "Interrupt", buttonStyle);
      intBtn.addEventListener("click", async () => {
        intBtn.disabled = true;
        try {
          const args = { kernel_id: k.id };
          if (!entry.local) args.peer_id = entry.peer_id;
          await callToolAndWait(host, "interrupt_kernel", args);
          host.notifications.show({ title: `Interrupted ${shortId(k.id)}`, tone: "success" });
        } catch (e) {
          host.notifications.show({ title: "Interrupt failed", description: String(e), tone: "error" });
        } finally {
          intBtn.disabled = false;
        }
      });

      const stopBtn = el("button", "Stop", buttonStyle);
      stopBtn.addEventListener("click", async () => {
        stopBtn.disabled = true;
        try {
          const args = { kernel_id: k.id };
          if (!entry.local) args.peer_id = entry.peer_id;
          await callToolAndWait(host, "stop_kernel", args);
          if (selectedKernel?.id === k.id) {
            selectedKernel = null;
            updateActiveBadge();
          }
          host.notifications.show({ title: `Stopped ${shortId(k.id)}`, tone: "success" });
          await refresh(false);
        } catch (e) {
          host.notifications.show({ title: "Stop failed", description: String(e), tone: "error" });
          stopBtn.disabled = false;
        }
      });

      actions.append(selBtn, intBtn, stopBtn);
      return [
        entry.local ? "this machine" : shortId(entry.peer_id),
        k.name,
        el("code", shortId(k.id), { fontFamily: mono, fontSize: "0.8rem" }),
        k.execution_state || "idle",
        actions,
      ];
    });

    kernelsTableHost.replaceChildren(
      makeTable(["Node", "Spec", "Kernel ID", "State", "Actions"], rows),
    );
  }

  function renderNodes(data) {
    const rows = [];
    const local = data?.this_node;
    if (local) {
      rows.push([
        "this machine",
        `${local.os || "?"}/${local.arch || "?"}`,
        local.worker ? "yes" : "no",
        local.jupyter_reachable ? "reachable" : local.error || "not configured",
        (local.kernelspecs || []).join(", ") || "—",
        String((local.kernels || []).length),
      ]);
    }
    for (const [peerId, info] of Object.entries(data?.peers || {})) {
      const s = info.summary || {};
      rows.push([
        shortId(peerId),
        `${s.os || "?"}/${s.arch || "?"}`,
        s.worker ? "yes" : "no",
        info.usable ? "reachable" : "unavailable",
        (s.kernelspecs || []).join(", ") || "—",
        String((s.kernels || []).length),
      ]);
    }
    nodesSection.replaceChildren(
      el("h3", "Mesh Jupyter Nodes", { fontSize: "0.95rem", margin: "0" }),
      makeTable(["Node", "Platform", "Worker", "Jupyter", "Kernelspecs", "Active"], rows),
    );
  }

  async function refresh(pingPeers = false) {
    try {
      const [nodesData, kernelsData] = await Promise.all([
        callTool(host, "list_nodes", { refresh: pingPeers }),
        callTool(host, "list_kernels", {}),
      ]);
      if (stopped) return;
      bannerError.textContent = "";
      latestNodes = nodesData;
      latestKernels = kernelsData?.kernels || [];
      updateDropdowns(nodesData);
      renderKernelsTable();
      renderNodes(nodesData);
    } catch (e) {
      if (!stopped) bannerError.textContent = `Could not reach jupyter-mesh: ${e}`;
    }
  }

  renderCells();
  updateActiveBadge();

  function schedule() {
    refresh(false).finally(() => {
      if (!stopped) refreshTimer = setTimeout(schedule, REFRESH_MS);
    });
  }
  schedule();

  return {
    unmount() {
      stopped = true;
      clearTimeout(refreshTimer);
      element.replaceChildren();
    },
  };
}
