(async () => {
  let fragment = location.hash.slice(1);
  history.replaceState(null, "", "/");
  const byId = id => document.getElementById(id);
  const status = byId("status");
  const next = byId("next");
  const publish = byId("publish");
  const cancel = byId("cancel");
  const consent = byId("consent");
  const seconds = byId("seconds");
  let expiryTimer;
  const root = "/api/v1/admin/setup-sessions";
  const options = {
    mode: "same-origin", redirect: "error", cache: "no-store",
    // The page's no-referrer policy also nulls Origin. Omit Referer separately.
    referrer: "", referrerPolicy: "same-origin",
  };

  function close(message) {
    if (expiryTimer) clearTimeout(expiryTimer);
    if (consent.open) consent.close();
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
    const { profile, launch_context, guided, configured } = await context.json();
    const guideName = configured ? "Live connection" : "Offline simulation";
    let approvedScope;
    if (guided) {
      byId("live").disabled = false;
      byId("review-mode").textContent = guideName;
      byId("availability").textContent = configured
        ? "Connect to this profile’s enabled service. Review access before sharing financial data."
        : "Offline simulation. Nothing will be published or shared.";
    }
    byId("profile").textContent = profile;
    byId("environment").textContent = launch_context === "cli" ? "command line" : "assistant environment";
    byId("identity").hidden = byId("wizard").hidden = byId("actions").hidden = false;

    const pages = ["assistant", "goal", "checks", "review", "guide"];
    function show(page, action, heading) {
      step = page;
      for (const id of pages) byId(id).hidden = page !== id;
      byId("step").textContent = page === "guide" ? guideName : `Step ${pages.indexOf(page) + 1} of 4`;
      byId("back").hidden = page !== "goal" && page !== "review";
      byId("again").hidden = page !== "checks" || revision?.phase !== "ready";
      next.textContent = action;
      status.textContent = "";
      if (heading) byId(heading).focus();
    }
    show("assistant", "Continue");

    const localTime = value => new Date(value).toLocaleString(undefined, {
      dateStyle: "medium", timeStyle: "long",
    });
    function reviewAccess(terms) {
      byId("review-title").textContent = `Review ${terms.recipient} access to ${terms.profile}`;
      byId("verified").textContent = "Your passkey identifies you. " +
        (revision.assistant === "chatgpt" ? "The signed exchange verifies ChatGPT." : "The exchange verifies Claude.");
      const changes = terms.operations.includes("taxonomy.category.present");
      const labels = {
        aggregate: "aggregates", balance: "balances", txn_amount: "transaction amounts",
        income_amount: "income amounts", category: "categories", txn_type: "transaction types",
        record_id: "record IDs",
      };
      approvedScope = changes ? "Reports and category changes" : "Reviewed reports";
      byId("operation").textContent = terms.purpose + ". " + (changes
        ? "Chat and AI Data share one connection. Reports only read data."
        : "Read only. No writes or SQL.");
      byId("changes").hidden = !changes;
      byId("changes").textContent = changes
        ? `These category changes remain in ${terms.profile} after you disconnect. ${terms.recipient} cannot deactivate or delete categories, run SQL or administer MoneyBin.`
        : "";
      byId("classes").textContent = "On this connection, " + terms.recipient + " can receive " +
        terms.classes.map(name => labels[name] ?? name).join(", ") + ".";
      byId("operations").textContent = terms.operations.join(" · ");
      byId("connection-end").textContent = terms.expires_at === null
        ? "Allow remembers access for this connection until revoked."
        : `Connection expires ${localTime(terms.expires_at)}.`;
      for (const [id, date] of [["decline-end", terms.decline_expires_at ?? terms.expires_at], ["review-end", terms.review_expires_at]]) {
        byId(id).dateTime = date;
        byId(id).textContent = localTime(date);
      }
      byId("standing").textContent = (terms.standing_consent ? "Already remembered. " : "No permission saved yet. ") +
        `Allow remembers sharing with ${terms.recipient} on the local profile ${terms.profile} until revoked. Earlier report approvals do not gain new permissions.`;
      byId("disclosure").textContent = terms.disclosure;
      consent.showModal();
    }

    function guide() {
      const { phase, preflight: result, decision_status: observed } = revision;
      const recipient = byId("recipient").textContent;
      const desktop = recipient === "Claude" ? "Claude Desktop" : "ChatGPT desktop";
      const leaseEnd = revision.session_bound ? "for this Mac session" : `until ${localTime(revision.unlock_expires_at)}`;
      const steps = {
        blocked: ["Check this Mac", "Retry check", "Resolve the blocked or unknown checks in the selected environment, then retry."],
        prepare_identity: ["Prepare private sign-in", "Prepare identity", "Verify Tailscale access and any required administrator approval. Set up Pocket ID privately before publication."],
        waiting_for_passkey: ["Register a passkey", "Check enrollment", "Pocket ID is configured. Register a passkey in Pocket ID before continuing."],
        review_publication: ["Review public address", "", `Publishing would expose this address for ${profile}. Protected operations still require approval.`],
        waiting_for_runtime: ["Wait for the owner", "Check runtime", `Reconnect ${desktop} or your foreground service for ${profile}. Setup cannot start it.`],
        ready_to_pair: ["Pair this browser", "Pair browser", `The runtime is ready. Keep this tab open and use this browser for ${recipient} sign-in.`],
        pairing_pending: ["Check pairing", "Check progress", `Exchange unverified. Paste the MCP URL into the remote connector in ${recipient} and return here after sign-in. No new access granted.`],
        review_access: ["Review access", "", "Choose Allow or Decline, or cancel without deciding."],
        decision_unconfirmed: ["Decision unconfirmed", "Check sharing status", observed
          ? `Connection approval ${observed.connection_approved ? "present" : "absent"}. Remembered sharing permission ${observed.standing_consent ? "present" : "absent"}. Cancel setup before starting a fresh review.`
          : "Check connection approval and remembered sharing permission. Setup will not repeat the decision or unlock the profile."],
        review_unlock: [`Unlock ${profile}`, "", "Resume for this Mac session, set a timer or cancel setup. Cancelling keeps the decision."],
        unlock_confirmed: ["Verify the connection", "Verify connection", `Unlock confirmed ${leaseEnd}. Check for a nonfinancial request from ${recipient} and current permission.`],
        verification_pending: ["Verify the connection", "Verify connection", `Waiting for a client probe and current permission. Ask ${recipient} to list MoneyBin tools without calling them or reading financial data, then verify again.`],
        verified: ["Review the connection", "", "Connection verified. Finish checks access again and closes setup."],
        approval_expired: ["Approval expired", "", "Cancel and start a fresh review. Check the lock separately with the status command."],
        unlock_expired: ["Unlock expired", "", "Cancel and start setup again. A fresh unlock is required."],
        ambiguous: ["Connection unclear", "", "More than one connection matches. Cancel setup and inspect connections for this profile. Disconnect unused connectors in the assistant before trying again."],
      };
      const [title, action, instruction] = steps[phase];
      byId("stage").textContent = title;
      byId("scope").textContent = `${recipient} · Checked from the ${byId("environment").textContent}` +
        (launch_context === "cli" ? ". Assistant environment unknown." : ".");
      byId("exposure").textContent = result.published
        ? (configured ? "Public address enabled. Protected operations require approval." : "Simulated publication only. No live access.")
        : "Private setup. No public address enabled.";
      const findings = byId("findings");
      const unlocked = ["unlock_confirmed", "verification_pending", "verified"].includes(phase);
      byId("sign-in").hidden = configured || Boolean(revision.unlock_expires_at || revision.terms || revision.choice || phase === "decision_unconfirmed");
      findings.hidden = !unlocked && (configured ? !["waiting_for_runtime", "ready_to_pair", "pairing_pending"].includes(phase) : byId("sign-in").hidden);
      findings.replaceChildren();
      for (const [label, value] of unlocked ? [
        ["Configured", profile], ["Reachable", "Yes"], ["Signed in", recipient],
        ["Approved", revision.choice === "allow" ? approvedScope : "Low aggregates"],
        ["Unlocked", leaseEnd],
        ["Verified", revision.verified_at ? localTime(revision.verified_at) : "Pending"],
      ] : configured ? [
        ["Profile", profile], ["Service", phase === "waiting_for_runtime" ? "Waiting for owner" : "Ready"],
        ["Sign-in", "Verify with your passkey during pairing"],
      ] : [
        ["Profile", result.profile], ["Required helpers", result.helpers],
        ["Private storage", result.storage], ["Owner session", result.owner],
        ["Local communication", result.communication],
        ["Pocket ID", result.identity ? "configured" : "unverified"],
        ["Registered passkey", result.passkey ? "verified" : "unverified"],
      ]) {
        const term = document.createElement("dt");
        const detail = document.createElement("dd");
        term.textContent = label;
        detail.textContent = value;
        findings.append(term, detail);
      }
      byId("copy").hidden = !["ready_to_pair", "pairing_pending"].includes(phase);
      byId("address").hidden = byId("copy").hidden && phase !== "review_publication";
      byId("address").textContent = result.address;
      show("guide", action);
      next.hidden = !action;
      // A held Enter on the preceding step must never activate publication.
      publish.hidden = phase !== "review_publication";
      byId("unlock").hidden = byId("lease").hidden = phase !== "review_unlock";
      byId("finish").hidden = phase !== "verified";
      byId("recovery").hidden = !result.published;
      byId("operator").textContent = `moneybin --profile ${profile} mcp remote`;
      clearTimeout(expiryTimer);
      if (unlocked || phase === "review_unlock") {
        if (unlocked) byId("exposure").textContent += " Dashboard creation and refresh remain unverified.";
        const grant = revision.approval_expires_at === null ? Infinity : Date.parse(revision.approval_expires_at);
        const lease = unlocked && !revision.session_bound ? Date.parse(revision.unlock_expires_at) : Infinity;
        if (Number.isFinite(Math.min(grant, lease))) expiryTimer = setTimeout(() => {
          revision.phase = grant < lease ? "approval_expired" : "unlock_expired";
          revision.next_action = "restart_setup";
          guide();
        }, Math.max(0, Math.min(grant, lease) - Date.now()));
      }
      if (phase === "review_unlock") {
        byId("decision").textContent = revision.choice === "allow"
          ? `${approvedScope}. Sharing permission remembered for ${recipient} on ${profile} until revoked.`
          : "Low aggregate reports only if otherwise permitted. No writes. Existing sharing permission is unchanged.";
        seconds.max = revision.unlock_lease_seconds;
        byId("limit").textContent = `Profile maximum · ${seconds.max} seconds`;
      }
      status.textContent = instruction;
      if (phase === "review_access") reviewAccess(revision.terms);
    }

    async function advance() {
      const action = revision?.next_action;
      if (action === "verify") {
        status.textContent = "Checking client activity and current permission…";
        return postStep("/verifications");
      }
      if (action === "pair_browser") {
        const popup = window.open("/handoff", "_blank");
        if (!popup) {
          status.textContent = "Allow the pairing tab for this local page, then retry.";
          return;
        }
        next.hidden = true;
        window.pairBrowser = async source => {
          if (source !== popup || source.origin !== location.origin) throw new Error();
          delete window.pairBrowser;
          try {
            const response = await request(path + "/pairings", "POST");
            if (!response.ok) throw new Error();
            tag = response.headers.get("ETag");
            const target = new URL("/setup/pair", revision.preflight.address).href;
            const current = await request(path, "GET");
            if (current.headers.get("ETag") !== tag) throw new Error();
            revision = await current.json();
            guide();
            return {target, proof: (await response.json()).proof};
          } catch {
            restart();
            throw new Error();
          }
        };
        return;
      }
      await postStep(action === "prepare_identity" ? "/preparations" : "/checks");
    }

    async function postStep(suffix, selection) {
      const response = await request(path + suffix, "POST", selection);
      if (!response.ok) {
        if (suffix === "/finish" || suffix === "/verifications") return restart();
        status.textContent = "Setup could not verify progress. Check again or cancel setup.";
        publish.hidden = true;
        next.hidden = false;
        next.textContent = "Check again";
        revision = null;
        return;
      }
      tag = response.headers.get("ETag");
      revision = await response.json();
      if (revision.phase === "completed") {
        return close(configured
          ? "Live setup complete. You can close this tab. Closing setup does not lock the profile."
          : "Offline simulation complete. No live access. You can close this tab.");
      }
      guide();
    }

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
        if (mode === "live") show("guide", "Checking…", "stage");
        else show("checks", "Checking…", "checked");
        status.textContent = "Starting the profile check…";
        const created = await request(root, "POST", {assistant, mode});
        if (created.status !== 201) return restart();
        path = created.headers.get("Location");
        tag = created.headers.get("ETag");
        if (mode === "live") await advance();
        else await check();
      } else if (step === "guide") {
        await advance();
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
    onClick("finish", async () => {
      if (revision?.next_action !== "finish") return;
      status.textContent = "Rechecking client activity and current permission…";
      await postStep("/finish");
    });
    for (const choice of ["allow", "decline"]) {
      onClick(choice, async () => {
        if (revision?.next_action !== "decide") return;
        consent.close();
        await postStep("/decisions", {revision: revision.terms.revision, choice});
      });
    }
    byId("lease").addEventListener("change", () => {
      const session = choice("duration") === "session";
      byId("timer").hidden = session;
      byId("unlock").textContent = session ? "Resume for this Mac session" : "Unlock for this duration";
    });
    onClick("unlock", async () => {
      if (revision?.next_action !== "unlock") return;
      const session = choice("duration") === "session";
      if (!session && !seconds.reportValidity()) return;
      try {
        await postStep("/unlocks", session ? {session_bound: true} : {duration_seconds: seconds.valueAsNumber});
      } catch {
        close("Unlock unconfirmed. Check the profile’s lock status before starting setup again.");
      }
    });
    onClick("publish", async () => {
      if (revision?.next_action === "confirm_publication") {
        await postStep("/publication-requests", {profile, address: revision.preflight.address});
      }
    });
    onClick("copy", async () => {
      try {
        await navigator.clipboard.writeText(byId("address").textContent);
        status.textContent = "MCP URL copied.";
      } catch {
        status.textContent = "Select the MCP URL above to copy it.";
      }
    });
    onClick("back", () => {
      if (step === "review") show("checks", "Review next steps", "checked");
      else show("assistant", "Continue", "choose");
    });
    async function cancelSetup() {
      status.textContent = "Cancelling setup…";
      const response = await request(path, "DELETE");
      if (!response.ok) return restart();
      close("Setup cancelled. You can close this tab.");
    }
    onClick("cancel", cancelSetup);
    onClick("cancel-review", cancelSetup);
    consent.addEventListener("cancel", event => {
      event.preventDefault();
      byId("cancel-review").click();
    });
  } catch {
    restart();
  }
})();
