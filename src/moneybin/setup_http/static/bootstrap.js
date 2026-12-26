(async () => {
  let fragment = location.hash.slice(1);
  history.replaceState(null, "", "/");
  const byId = id => document.getElementById(id);
  const status = byId("status");
  const next = byId("next");
  const cancel = byId("cancel");
  const root = "/api/v1/admin/setup-sessions";
  const options = {
    mode: "same-origin", redirect: "error", cache: "no-store",
    // The page's no-referrer policy also nulls Origin. Omit Referer separately.
    referrer: "", referrerPolicy: "same-origin",
  };

  function close(message) {
    byId("wizard").hidden = byId("actions").hidden = true;
    status.textContent = message;
  }
  const restart = () => close("Setup is unavailable. Stop the command with Ctrl+C if it is still running, then start setup again.");
  if (!fragment) return restart();

  try {
    const exchange = await fetch("/bootstrap", {
      ...options, method: "POST", headers: { "X-MoneyBin-Launch": fragment },
    });
    fragment = "";
    if (!exchange.ok) return restart();
    const { proof } = await exchange.json();
    let path = "/bootstrap";
    let tag;
    let revision;
    let step;
    let busy = false;
    async function request(url, method, selection) {
      const headers = { "X-MoneyBin-Proof": proof };
      if (method === "POST") headers["Idempotency-Key"] = crypto.randomUUID();
      if (tag && method !== "GET") headers["If-Match"] = tag;
      if (selection) headers["Content-Type"] = "application/json";
      const response = await fetch(url, {
        ...options, method, headers, body: JSON.stringify(selection),
      });
      if (!response.ok && response.status !== 503) throw new Error();
      return response;
    }
    const context = await request("/context", "GET");
    if (!context.ok) return restart();
    const { profile, launch_context } = await context.json();
    byId("profile").textContent = profile;
    byId("environment").textContent = launch_context === "cli" ? "command line" : "assistant environment";
    byId("identity").hidden = byId("wizard").hidden = byId("actions").hidden = false;

    const pages = ["assistant", "goal", "checks", "review"];
    function show(page, action, heading) {
      step = page;
      for (const id of pages) byId(id).hidden = page !== id;
      byId("step").textContent = `Step ${pages.indexOf(page) + 1} of 4`;
      byId("back").hidden = page !== "goal" && page !== "review";
      byId("again").hidden = page !== "checks" || revision?.phase !== "ready";
      next.textContent = action;
      status.textContent = "";
      if (heading) byId(heading).focus();
    }
    show("assistant", "Continue");

    async function check() {
      status.textContent = "Checking registration… Cancel setup is unavailable during the check.";
      const response = await request(path + "/checks", "POST");
      if (response.status === 503) {
        revision = null;
        byId("result").textContent = "";
        show("checks", "Retry check");
        status.textContent = "Registration could not be checked. Retry or cancel setup.";
        return;
      }
      tag = response.headers.get("ETag");
      revision = await response.json();
      const ready = revision.phase === "ready" && revision.handoff;
      const finding = revision.checks.find(check => check.code === "profile");
      const remedy = finding.remedy === "complete_registration"
        ? "This profile directory lacks registration." : "This profile is missing.";
      byId("result").textContent = ready ? "Profile registered." :
        `${remedy} Run moneybin profile create ${profile} in the same home, then retry.`;
      show("checks", ready ? "Review next steps" : "Retry check");
      status.textContent = ready ? "Check complete. Review the next steps." : byId("result").textContent;
    }

    async function review() {
      status.textContent = "Verifying the current setup session…";
      const response = await request(path, "GET");
      if (!response.ok || !tag || response.headers.get("ETag") !== tag) return restart();
      const current = await response.json();
      if (current.phase !== "ready" || !current.handoff || current.handoff !== revision.handoff) return restart();
      const local = revision.handoff !== "export_review";
      byId("local").hidden = !local;
      byId("snapshot").hidden = local;
      byId("shared").hidden = revision.handoff !== "chatgpt-desktop";
      const name = byId("recipient").textContent;
      byId("handoff").textContent = local ? `Set up ${name} desktop` : `Review an export for ${name}`;
      byId("command").textContent = local
        ? `moneybin --profile ${profile} mcp install --print --client ${revision.handoff}`
        : `moneybin --profile ${profile} export report --help`;
      show("review", "Finish", "handoff");
    }

    function onClick(button, run) {
      byId(button).addEventListener("click", async () => {
        if (busy) return;
        cancel.disabled = busy = true;
        try { await run(); } catch { restart(); } finally { cancel.disabled = busy = false; }
      });
    }
    const choice = name => document.querySelector(`input[name="${name}"]:checked`).value;
    onClick("next", async () => {
      if (step === "assistant") {
        byId("recipient").textContent = choice("assistant") === "claude" ? "Claude" : "ChatGPT";
        show("goal", "Check profile", "purpose");
      } else if (step === "goal") {
        const assistant = choice("assistant");
        const mode = choice("goal");
        byId("selection").textContent = byId("recipient").textContent +
          (mode === "local" ? " · Local assistant" : " · Snapshot export");
        show("checks", "Checking…", "checked");
        status.textContent = "Starting the profile check…";
        const created = await request(root, "POST", {assistant, mode});
        if (created.status !== 201) return restart();
        path = created.headers.get("Location");
        tag = created.headers.get("ETag");
        await check();
      } else if (step === "checks") {
        if (revision?.phase === "ready") await review();
        else await check();
      } else {
        status.textContent = "Finishing the review…";
        const response = await request(path + "/finish", "POST");
        if (!response.ok || (await response.json()).phase !== "completed") return restart();
        close("Review complete. Nothing installed, exported or shared. You can close this tab.");
      }
    });
    onClick("again", check);
    onClick("back", () => {
      if (step === "review") show("checks", "Review next steps", "checked");
      else show("assistant", "Continue", "choose");
    });
    onClick("cancel", async () => {
      status.textContent = "Cancelling setup…";
      const response = await request(path, "DELETE");
      if (!response.ok) return restart();
      close("Setup cancelled. You can close this tab.");
    });
  } catch {
    restart();
  }
})();
