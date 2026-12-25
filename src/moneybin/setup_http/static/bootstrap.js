(async () => {
  let fragment = location.hash.slice(1);
  history.replaceState(null, "", "/");
  const status = document.getElementById("status");
  const cancel = document.getElementById("cancel");
  const options = {
    mode: "same-origin", redirect: "error", cache: "no-store",
    // The page's no-referrer policy also nulls Origin. Omit Referer separately.
    referrer: "", referrerPolicy: "same-origin",
  };

  function restart() {
    status.textContent = "Setup is unavailable. Start setup again from the terminal.";
  }
  if (!fragment) return restart();

  try {
    const exchange = await fetch("/bootstrap", {
      ...options, method: "POST", headers: { "X-MoneyBin-Launch": fragment },
    });
    fragment = "";
    if (!exchange.ok) return restart();
    const { proof } = await exchange.json();
    const request = (path, method) => fetch(path, {
      ...options, method, headers: { "X-MoneyBin-Proof": proof },
    });
    status.textContent = "Local setup is open.";
    cancel.hidden = false;
    cancel.addEventListener("click", async () => {
      cancel.disabled = true;
      try {
        const response = await request("/bootstrap", "DELETE");
        if (!response.ok) return restart();
        status.textContent = "Setup cancelled. You can close this tab.";
      } catch {
        restart();
      }
    });
  } catch {
    restart();
  }
})();
