// Page: models and AI agents — the full gateway catalog and one-click agent setup.
import { api, derivedAPIBase, hasSession } from "../api.js";
import { $, el, emptyRow, formatNumber, openDialog, copyText, toast } from "../ui.js";

const BRIDGE = "http://127.0.0.1:8082";
const SELECTED_KEY = "proxy-llm.agents.model";

const AGENT_DEFS = [
  { id: "opencode", name: "OpenCode (Desktop / CLI)", hint: "~/.config/opencode/opencode.json + opencode.jsonc — all models" },
  { id: "hermes", name: "Hermes Agent", hint: "~/.hermes/config.yaml — provider ofu-vps + all models" },
  { id: "claude-code", name: "Claude Code", hint: "~/.claude/settings.json — Anthropic Messages endpoint" },
  { id: "codex", name: "Codex CLI", hint: "~/.codex/config.toml — Responses API" },
  { id: "cline", name: "Cline", hint: "~/.cline/data/settings/providers.json" },
  { id: "continue", name: "Continue", hint: "~/.continue/config.yaml — all models" },
  { id: "aider", name: "Aider", hint: "~/.aider.conf.yml" },
  { id: "openclaw", name: "OpenClaw", hint: "~/.openclaw/config.json" },
  { id: "generic", name: "Any other agent", hint: "Copy the base URL, API key and model" },
];

let models = [];
let bridge = null;
let bridgeAgents = new Map();
let selectedModel = "auto";
let loading = false;
let loadError = "";
let wired = false;

try {
  selectedModel = localStorage.getItem(SELECTED_KEY) || "auto";
} catch {
  selectedModel = "auto";
}

function rememberModel(id) {
  selectedModel = id;
  try {
    localStorage.setItem(SELECTED_KEY, id);
  } catch {
    // Private mode: selection lives for this page view only.
  }
}

function providerOf(model) {
  const id = model.id || "";
  if (id === "auto" || id === "strong" || model.owned_by === "proxy-llm/chain") return "Chain";
  if (id.startsWith("kilo/") || model.owned_by === "proxy-llm/kilo") return "Kilo";
  if (id.startsWith("llm7/") || model.owned_by === "proxy-llm/llm7") return "LLM7";
  if (id.startsWith("ovh/") || model.owned_by === "proxy-llm/ovh") return "OVH";
  return "Zen";
}

function modelInfo(model) {
  const meta = model.metadata || {};
  const context = model.context_window || model.context_length || meta.context_window || meta.context_length || 0;
  const output = model.max_tokens || model.max_output || meta.max_output || meta.max_tokens || 0;
  const reasoning = Boolean(model.reasoning ?? meta.reasoning);
  const vision =
    Boolean(model.vision) ||
    (Array.isArray(meta.input_modalities) && meta.input_modalities.includes("image")) ||
    (Array.isArray(model.input_modalities) && model.input_modalities.includes("image"));
  const tools = Boolean(model.tools ?? meta.tool_call ?? true);
  return { context, output, reasoning, vision, tools };
}

function chip(text, tone = "") {
  return el("span", { class: `model-cap ${tone}`.trim(), text });
}

function renderModels() {
  const host = $("#agents-models");
  if (!host) return;
  host.replaceChildren();
  const query = ($("#agents-model-search")?.value || "").trim().toLowerCase();
  const filtered = models.filter((model) => {
    if (!query) return true;
    const provider = providerOf(model);
    return `${model.id || ""} ${provider}`.toLowerCase().includes(query);
  });
  const count = $("#agents-model-count");
  if (count) count.textContent = `${filtered.length} / ${models.length} models`;
  const selected = $("#agents-selected");
  if (selected) selected.textContent = `Selected for agent configs: ${selectedModel}`;
  for (const model of filtered) {
    const info = modelInfo(model);
    const provider = providerOf(model);
    const active = model.id === selectedModel;
    const use = el("button", {
      type: "button",
      class: `btn btn-sm ${active ? "btn-primary" : ""}`.trim(),
      text: active ? "Selected" : "Use",
    });
    use.addEventListener("click", () => {
      rememberModel(model.id);
      renderModels();
      toast(`Default model: ${model.id}`);
    });
    const copy = el("button", { type: "button", class: "btn btn-sm btn-ghost", text: "Copy ID" });
    copy.addEventListener("click", () => copyText(model.id));
    const capabilities = [];
    if (info.reasoning) capabilities.push(chip("reasoning", "tone-reason"));
    if (info.vision) capabilities.push(chip("vision", "tone-vision"));
    if (info.tools) capabilities.push(chip("tools"));
    const row = el("tr", { class: active ? "is-selected" : "" }, [
      el("td", { class: "mono", text: model.id }),
      el("td", {}, [el("span", { class: `provider-badge provider-${provider.toLowerCase()}`, text: provider })]),
      el("td", { class: "num", text: info.context ? formatNumber(info.context) : "—" }),
      el("td", { class: "num", text: info.output ? formatNumber(info.output) : "—" }),
      el("td", {}, [el("div", { class: "model-caps" }, capabilities.length ? capabilities : [chip("chat")])]),
      el("td", {}, [el("div", { class: "agent-actions" }, [use, copy])]),
    ]);
    host.append(row);
  }
  if (!filtered.length) {
    emptyRow(host, 6, loadError || (models.length ? "No matching models" : "Loading models…"));
  }
}

function bridgeRequest(path, options = {}) {
  const headers = { ...(options.headers || {}) };
  if (options.body) headers["Content-Type"] = "application/json";
  return fetch(`${BRIDGE}${path}`, { ...options, headers }).then(async (response) => {
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(data.error?.message || `HTTP ${response.status}`);
    return data;
  });
}

async function detectBridge() {
  try {
    const health = await bridgeRequest("/health");
    if (!health.ok) throw new Error("helper is not ready");
    const [info, agents] = await Promise.all([bridgeRequest("/info"), bridgeRequest("/agents")]);
    bridge = info;
    bridgeAgents = new Map((agents.agents || []).map((agent) => [agent.id, agent]));
  } catch {
    bridge = null;
    bridgeAgents = new Map();
  }
}

function setBridgeStatus() {
  const status = $("#agents-bridge-status");
  if (!status) return;
  if (bridge) {
    status.textContent = `Local helper: connected · ${bridge.base_url || "127.0.0.1:8082"}`;
    status.className = "agent-bridge-status ok";
  } else {
    status.textContent = "Local helper: offline — run scripts/tunnel.sh install";
    status.className = "agent-bridge-status bad";
  }
  const base = $("#agents-base-url");
  if (base) base.value = bridge?.base_url || `${derivedAPIBase()}/v1`;
}

function showPreview(title, data) {
  const body = el("div", { class: "stack" });
  if (Array.isArray(data.notes) && data.notes.length) {
    body.append(el("p", { class: "section-caption", text: data.notes.join(" ") }));
  }
  for (const file of data.files || []) {
    const copy = el("button", { type: "button", class: "btn btn-sm btn-ghost", text: "Copy" });
    copy.addEventListener("click", () => copyText(file.content));
    body.append(
      el("div", { class: "code-card" }, [
        el("div", { class: "code-head" }, [el("span", { class: "mono", text: file.path }), copy]),
        el("pre", {}, [el("code", { text: file.content })]),
      ]),
    );
  }
  openDialog({
    title,
    size: "dialog-lg",
    body,
    actions: [{ label: "Close", kind: "btn-primary" }],
  });
}

function offlineSnippet(agent) {
  const base = derivedAPIBase().replace(/\/$/, "");
  if (agent.id === "generic" || agent.id === "opencode") {
    return {
      files: [
        {
          path: "Configuration",
          content: `Base URL: ${base}/v1\nAPI key: YOUR_API_KEY\nModel: ${selectedModel}\nAnthropic base URL: ${base}`,
        },
      ],
      notes: ["Start the local helper (scripts/tunnel.sh install) to install configs with one click."],
    };
  }
  return {
    files: [
      {
        path: "Configuration",
        content: `Base URL: ${base}/v1\nAPI key: YOUR_API_KEY\nModel: ${selectedModel}`,
      },
    ],
    notes: ["Start the local helper (scripts/tunnel.sh install) to install configs with one click."],
  };
}

async function previewAgent(agent) {
  let data;
  if (!bridge || agent.id === "generic") {
    if (!bridge) {
      showPreview(agent.name, offlineSnippet(agent));
      return;
    }
  }
  try {
    const query = new URLSearchParams({ agent: agent.id, model: selectedModel });
    for (const model of models) query.append("models", model.id);
    data = await bridgeRequest(`/preview?${query.toString()}`);
  } catch (error) {
    toast(error.message, true);
    return;
  }
  showPreview(data.name || agent.name, data);
}

async function applyAgent(agent, button) {
  if (!bridge) {
    toast("Local helper is offline. Run scripts/tunnel.sh install on this Mac.", true);
    return;
  }
  button.disabled = true;
  try {
    const result = await bridgeRequest("/apply", {
      method: "POST",
      body: JSON.stringify({
        agent: agent.id,
        model: selectedModel,
        models: models.map((model) => model.id),
      }),
    });
    const files = (result.files || []).map((file) => file.path).join(", ");
    toast(`${result.name || agent.name}: saved ${files || "OK"}`);
    await reloadAgents();
  } catch (error) {
    toast(error.message, true);
  } finally {
    button.disabled = false;
  }
}

async function undoAgent(agent, button) {
  if (!bridge) return;
  button.disabled = true;
  try {
    const result = await bridgeRequest("/undo", {
      method: "POST",
      body: JSON.stringify({ agent: agent.id }),
    });
    toast(`${result.name || agent.name}: removed`);
    await reloadAgents();
  } catch (error) {
    toast(error.message, true);
  } finally {
    button.disabled = false;
  }
}

function renderAgents() {
  const host = $("#agents-list");
  if (!host) return;
  host.replaceChildren();
  for (const def of AGENT_DEFS) {
    const status = bridgeAgents.get(def.id) || {};
    const configured = Boolean(status.configured);
    const card = el("div", { class: `agent-card${configured ? " is-configured" : ""}` });
    card.append(
      el("div", { class: "agent-card-head" }, [
        el("h3", { text: def.name }),
        el("span", { class: `agent-state ${configured ? "ok" : ""}`.trim(), text: configured ? "Configured" : "Not configured" }),
      ]),
      el("p", { class: "agent-hint", text: def.hint }),
    );
    if (status.paths?.length) {
      card.append(el("p", { class: "agent-paths mono", text: status.paths.join(" · ") }));
    }
    const actions = el("div", { class: "agent-actions" });
    const preview = el("button", { type: "button", class: "btn btn-sm btn-ghost", text: "Preview" });
    preview.addEventListener("click", () => previewAgent({ ...def, ...status }));
    actions.append(preview);
    if (def.id === "generic") {
      const copy = el("button", { type: "button", class: "btn btn-sm btn-primary", text: "Copy settings" });
      copy.addEventListener("click", () => previewAgent({ ...def, ...status }));
      actions.append(copy);
    } else {
      const apply = el("button", {
        type: "button",
        class: "btn btn-sm btn-primary",
        text: configured ? "Update" : "Add with one click",
        disabled: !bridge,
        title: bridge ? "Write the config file on this Mac" : "Run scripts/tunnel.sh install first",
      });
      apply.addEventListener("click", () => applyAgent({ ...def, ...status }, apply));
      actions.append(apply);
      if (configured) {
        const remove = el("button", { type: "button", class: "btn btn-sm btn-danger", text: "Remove", disabled: !bridge });
        remove.addEventListener("click", () => undoAgent({ ...def, ...status }, remove));
        actions.append(remove);
      }
    }
    card.append(actions);
    host.append(card);
  }
}

async function reloadAgents() {
  await detectBridge();
  setBridgeStatus();
  renderAgents();
}

async function load() {
  if (loading) return;
  loading = true;
  loadError = "";
  const refresh = $("#agents-refresh");
  if (refresh) refresh.disabled = true;
  try {
    const [catalog] = await Promise.allSettled([api("/api/chain/models"), detectBridge()]);
    if (!hasSession()) return;
    if (catalog.status === "fulfilled") {
      models = Array.isArray(catalog.value?.data) ? catalog.value.data : [];
      if (models.length && !models.some((model) => model.id === selectedModel)) {
        rememberModel(models[0].id);
      }
    } else {
      loadError = catalog.reason?.message || "Could not load models";
      toast(loadError, true);
    }
    setBridgeStatus();
    renderModels();
    renderAgents();
  } finally {
    loading = false;
    if (refresh) refresh.disabled = false;
  }
}

export default {
  id: "agents",
  title: "Models & Agents",
  sub: "All gateway models and one-click setup for AI agents.",
  init() {
    if (wired) return;
    wired = true;
    $("#agents-model-search")?.addEventListener("input", renderModels);
    $("#agents-refresh")?.addEventListener("click", () => load());
    $("#agents-copy-base")?.addEventListener("click", () => copyText($("#agents-base-url")?.value || ""));
  },
  show() {
    renderModels();
    setBridgeStatus();
    load();
  },
  refresh: load,
};
