(async () => {
  try {
    const handoff = await window.opener.pairBrowser(window);
    window.opener = null;
    const form = document.forms[0];
    form.action = handoff.target;
    form.elements.proof.value = handoff.proof;
    form.submit();
    form.remove();
  } catch {
    document.querySelector("p").textContent = "Pairing unavailable. Return to setup and restart.";
  }
})();
