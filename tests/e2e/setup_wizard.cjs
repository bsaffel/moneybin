// Exercise the browser's own Origin, cookie, referrer, CSP and keyboard behavior.
const assert = require("node:assert/strict");
const { chromium } = require("playwright");
const [assistant, mode] = process.argv.slice(2);
const expiry = mode === "guided-expiry";
const configured = mode === "configured";
const session = mode === "guided-session" || configured;
const guided = mode === "guided" || expiry || session;
const url = require("node:fs").readFileSync(0, "utf8");
const { origin } = new URL(url);
const pairURL = "https://moneybin.example.invalid/setup/pair";
const proof = "p".repeat(43);
let stage = "opening Chromium";

async function exercise(browser) {
  const light = assistant === "chatgpt";
  const page = await browser.newPage({
    colorScheme: light ? "light" : "dark", reducedMotion: "reduce",
    viewport: {width: light ? 375 : 1024, height: 750},
  });
  const context = page.context();
  context.setDefaultTimeout(4000);
  if (expiry) await page.clock.install();
  const requests = [];
  let pairCount = 0;
  const redirect = guided && assistant === "chatgpt";
  const redirectURL = origin + "/unexpected-redirect";
  let blockedRedirects = 0;
  let releaseCheck;
  const pendingCheck = new Promise(resolve => { releaseCheck = resolve; });
  let violations = 0;
  context.on("weberror", () => violations++);
  context.on("console", msg => {
    if (msg.text().includes(proof)) violations++;
    if (!/Content Security Policy/i.test(msg.text())) return;
    if (redirect && pairCount === 1 && msg.text().includes("form-action " + pairURL)) {
      blockedRedirects++;
    } else violations++;
  });
  await context.route("**/*", async route => {
    const request = route.request();
    const target = new URL(request.url());
    if (guided && request.url() === pairURL) {
      pairCount++;
      if (redirect) return route.fulfill({status: 303, headers: {location: redirectURL}});
      return route.fulfill({status: 204});
    }
    if (target.origin !== origin) {
      violations++;
      return route.abort();
    }
    requests.push(request);
    if (!guided && target.pathname.endsWith("/checks") &&
        requests.filter(r => r.url().endsWith("/checks")).length === 1) {
      await pendingCheck;
      return route.fulfill({status: 503, json: {code: "unavailable", next_action: "retry"}});
    }
    return route.continue();
  });
  const button = name => page.getByRole("button", {name, exact: true});
  const key = value => page.keyboard.press(value);
  stage = "exchanging the launch fragment";
  const main = await page.goto(url);
  assert.equal(main.headers()["referrer-policy"], "no-referrer");
  assert(main.headers()["content-security-policy"].includes("form-action 'none'"));
  await page.getByText("example", {exact: true}).waitFor();
  assert(page.url() === origin + "/");
  assert.equal(await page.evaluate(() => getComputedStyle(document.body).backgroundColor),
    light ? "rgb(246, 244, 239)" : "rgb(20, 19, 17)");
  assert(await page.evaluate(() => !document.getAnimations().length));
  stage = "choosing an assistant by keyboard";
  await key("Tab");
  if (light) await key("ArrowDown");
  assert(await page.getByRole("radio", {name: light ? /ChatGPT/ : /Claude/}).isChecked());
  assert(await page.evaluate(() => getComputedStyle(document.activeElement).outlineStyle === "solid"));
  await key("Tab");
  await key("Enter");
  await button("Back").press("Enter");
  await button("Continue").press("Enter");
  stage = "checking availability of live access";
  const live = page.getByRole("radio", {name: /Live access/});
  assert.equal(await live.isEnabled(), guided);
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  if (guided) {
    await live.press("Space");
    await button("Check profile").press("Enter");
    if (configured) {
      await button("Pair browser").waitFor();
      assert.doesNotMatch(await page.locator("main").innerText(), /simulat|verified passkey/i);
      assert(!requests.some(r => /preparations|publication-requests/.test(r.url())));
    } else {
      stage = "holding Enter through identity preparation";
      await button("Prepare identity").focus();
      await page.keyboard.down("Enter");
      const publish = button("Simulate publication");
      await publish.waitFor();
      await page.keyboard.down("Enter");
      await page.keyboard.up("Enter");
      stage = "checking that repeated Enter did not submit publication";
      const publications = () => requests.filter(r => r.url().endsWith("/publication-requests"));
      assert.equal(publications().length, 0);
      stage = "checking that publication requires fresh focus";
      assert(await publish.evaluate(node => document.activeElement !== node));
      await page.getByText("https://moneybin.example.invalid/mcp", {exact: true}).waitFor();
      assert.match(await page.getByRole("status").innerText(), /example/);
      assert(await button("Copy MCP URL").isHidden());
      assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      stage = "confirming the reviewed publication by keyboard";
      await key("Tab");
      assert(await publish.evaluate(node => document.activeElement === node));
      await key("Enter");
      await button("Check runtime").press("Enter");
      assert.equal(publications().length, 1);
    }
    stage = "submitting a one-use proof from the handoff window";
    const [request] = await Promise.all([
      context.waitForEvent("request", request => request.url() === pairURL),
      button("Pair browser").press("Enter"),
    ]);
    stage = "checking the handoff window";
    assert(request.isNavigationRequest() && request.resourceType() === "document");
    assert(request.frame() !== page.mainFrame() && !request.frame().parentFrame());
    assert.equal(request.frame().url(), origin + "/handoff");
    stage = "checking the handoff form";
    assert.equal(request.method(), "POST");
    assert.equal(request.postData(), "proof=" + proof);
    const headers = await request.allHeaders();
    stage = "checking the handoff headers";
    assert(!JSON.stringify(headers).includes(proof));
    assert.equal(headers.origin, origin);
    assert.equal(headers.referer, origin + "/");
    assert.equal(headers["content-type"], "application/x-www-form-urlencoded");
    if (!redirect) assert.equal((await request.response()).status(), 204);
    stage = "checking that the browser response does not verify the exchange";
    const unverified = page.getByRole("status").filter({hasText: /exchange unverified/i});
    await unverified.waitFor();
    const [progress] = await Promise.all([
      page.waitForResponse("**/checks"),
      button("Check progress").press("Enter"),
    ]);
    assert(progress.ok() && progress.request().method() === "POST");
    assert.equal((await progress.json()).phase, "pairing_pending");
    await unverified.waitFor();
    for (const tab of context.pages()) {
      assert(!tab.url().includes(proof) && !(await tab.content()).includes(proof));
      assert(await tab.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    }
    stage = "requiring a fresh keystroke for the verified review";
    await button("Check progress").focus();
    await page.keyboard.down("Enter");
    const dialog = page.getByRole("dialog");
    await dialog.waitFor();
    await page.keyboard.down("Enter");
    await page.keyboard.up("Enter");
    const posts = suffix => requests.filter(r => r.url().endsWith(suffix));
    assert.equal(posts("/decisions").length, 0);
    const terms = await dialog.innerText();
    assert(terms.includes(light ? "ChatGPT" : "Claude") && terms.includes("example"));
    assert.match(terms, /reports\.read/);
    assert.equal(await dialog.getByRole("checkbox").count(), 0);
    if (configured) {
      assert.doesNotMatch(terms, /simulation|no writes or SQL/i);
      assert.match(terms, /chat and (AI )?Data/i);
      assert.match(terms, /create or reactivate categories/i);
      assert.match(terms, /remain|persist/i);
      assert.match(terms, /transaction types.*record IDs/i);
      assert.match(terms, /cannot deactivate.*delete.*SQL.*admin/i);
      assert.match(terms, /Decline[^.]+no writes/i);
    } else {
      assert.match(terms, /No writes or SQL/);
      assert.doesNotMatch(terms, /reactivate categories/i);
    }
    assert.match(terms, /transaction amounts/i);
    assert.match(terms, /until revoked/i);
    assert.match(terms, /Low aggregate reports/);
    if (session) {
      assert.match(terms, /this connection until revoked/i);
      assert.match(terms, /Low aggregate reports until/i);
      assert.doesNotMatch(terms, /1970|invalid date/i);
    } else {
      assert.match(terms, /connection expires/i);
    }
    assert.match(terms, /already unlocked.*immediately/i);
    assert.match(terms, /review expires/i);
    if (light) assert.match(terms, /signed exchange/i);
    assert(await dialog.evaluate(node => node.scrollWidth <= node.clientWidth));
    stage = "choosing once without unlocking";
    const choice = light ? "Decline" : "Allow";
    await button(choice).focus();
    await page.keyboard.down("Enter");
    const unlock = button("Resume for this Mac session");
    await unlock.waitFor();
    await page.keyboard.down("Enter");
    await page.keyboard.up("Enter");
    assert.equal(posts("/decisions").length, 1);
    assert.deepEqual(posts("/decisions")[0].postDataJSON(), {revision: "review-token", choice: choice.toLowerCase()});
    assert.equal(posts("/unlocks").length, 0);
    assert(await unlock.evaluate(node => document.activeElement !== node));
    assert.match(await page.locator("main").innerText(), /other approved connections/i);
    const duration = page.getByRole("spinbutton");
    assert(await duration.isHidden());
    if (session) {
      stage = "resuming explicitly for this Mac session";
      await unlock.focus();
    } else {
      stage = "requesting a bounded unlock";
      await page.getByRole("radio", {name: "Set a timer"}).check();
      await duration.fill("60");
      await key("Enter");
      assert.equal(posts("/unlocks").length, 0);
      await key("Tab");
      assert(await button("Unlock for this duration").evaluate(node => document.activeElement === node));
    }
    await key("Enter");
    await page.getByRole("status").filter({hasText: /unlock confirmed/i}).waitFor();
    assert.equal(posts("/unlocks").length, 1);
    assert.deepEqual(posts("/unlocks")[0].postDataJSON(), session ? {session_bound: true} : {duration_seconds: 60});
    if (session) assert.match(await page.getByRole("status").innerText(), /Mac session/i);
    assert(await page.locator("#unlock").isHidden() && await button("Finish").isHidden());
    stage = "checking the client without requesting financial rows";
    const verify = button("Verify connection");
    const status = page.getByRole("status");
    assert.equal(await status.getAttribute("aria-atomic"), "true");
    await verify.press("Enter");
    await status.filter({hasText: /waiting for .* probe/i}).waitFor();
    assert(await button("Finish").isHidden());
    assert(await verify.evaluate(node => document.activeElement === node &&
      getComputedStyle(node).outlineStyle === "solid"));
    const [verified] = await Promise.all([
      page.waitForResponse("**/verifications"), key("Enter"),
    ]);
    await status.filter({hasText: /connection verified/i}).waitFor();
    const receipt = await page.locator("main").innerText();
    for (const state of ["Configured", "Reachable", "Signed in", "Approved", "Unlocked", "Verified"]) {
      assert(receipt.includes(state));
    }
    assert.match(receipt, /dashboard.*unverified/i);
    assert.match(receipt, /revoke --grant/);
    assert.match(receipt, /disable/);
    assert.match(receipt, /lock/);
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth &&
      !document.getAnimations().length && !localStorage.length && !sessionStorage.length));
    assert.equal(posts("/verifications").length, 2);
    assert.equal(posts("/finish").length, 0);
    if (expiry) {
      stage = "expiring the verified lease in the browser";
      await button("Finish").waitFor();
      await page.clock.fastForward(61000);
      await status.filter({hasText: /fresh unlock is required/i}).waitFor();
      await page.getByRole("heading", {name: "Unlock expired"}).waitFor();
      assert(await button("Finish").isHidden() && await verify.isHidden());
      stage = "cancelling only the expired setup session by keyboard";
      await button("Cancel setup").press("Enter");
      await status.filter({hasText: /cancelled/}).waitFor();
      const deletes = requests.filter(r => r.method() === "DELETE");
      assert.equal(deletes.length, 1);
      assert.equal(deletes[0].url(), origin + "/api/v1/admin/setup-sessions/" + (await verified.json()).id);
      assert.equal(deletes[0].headers()["if-match"], verified.headers().etag);
      assert.equal(posts("/finish").length, 0);
    } else {
      await button("Finish").press("Enter");
      await status.filter({hasText: configured ? /live setup complete/i : /simulation complete/i}).waitFor();
    }
    assert.equal(posts("/unlocks").length, 1);
    stage = "checking the handoff count and redirect policy";
    assert.equal(pairCount, 1);
    assert.equal(blockedRedirects, redirect ? 1 : 0);
  } else if (mode === "live") {
    await button("Cancel setup").press("Enter");
    await page.getByRole("status").filter({hasText: /cancelled/}).waitFor();
    assert(!requests.some(r => r.url().includes("/api/")));
  } else {
    stage = "retrying a temporary failure";
    if (mode === "snapshot") await page.getByRole("radio", {name: /Snapshot/}).press("Space");
    const started = page.waitForRequest("**/checks");
    await button("Check profile").press("Enter");
    await started;
    const cancel = button("Cancel setup");
    assert(await cancel.isDisabled());
    assert.match(await page.getByRole("status").innerText(), /checking registration/i);
    assert(await page.evaluate(() => document.activeElement.id === "checked"));
    releaseCheck();
    await button("Retry check").waitFor();
    assert(await cancel.isEnabled());
    assert(await page.evaluate(() => document.activeElement.id === "checked"));
    await button("Retry check").press("Enter");
    await button("Review next steps").press("Enter");
    stage = "reviewing the selected handoff";
    await button("Finish").waitFor();
    const review = await page.locator("main").innerText();
    assert(review.includes(mode === "snapshot" ? "export report --help" : "--client " + assistant + "-desktop"));
    assert(review.includes("--profile example"));
    if (mode === "snapshot") assert(/cloud copy/i.test(review) && /unverified/i.test(review));
    await button("Back").press("Enter");
    await button("Review next steps").press("Enter");
    await button("Finish").press("Enter");
    await page.getByRole("status").filter({hasText: /complete/}).waitFor();
    const checks = requests.filter(r => r.url().endsWith("/checks"));
    assert.equal(checks.length, 2);
    assert.notEqual(checks[0].headers()["idempotency-key"], checks[1].headers()["idempotency-key"]);
    assert.equal(checks[1].headers()["if-match"], '"1"');
  }
  stage = "checking privacy and request headers";
  assert.equal(violations, 0);
  for (const request of requests) {
    assert(!request.url().includes(proof) && !request.postData()?.includes(proof));
    const headers = await request.allHeaders();
    assert(!JSON.stringify(headers).includes(proof));
    assert(!headers.referer);
    if (request.method() !== "GET") assert(headers.origin === origin);
  }
}

(async () => {
  const browser = await chromium.launch();
  try { await exercise(browser); } finally { await browser.close(); }
})().catch(() => {
  // A Playwright error can contain the entire launch URL.
  console.error("Local setup failed while " + stage);
  process.exitCode = 1;
});
