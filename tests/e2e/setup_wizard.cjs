// Exercise the browser's own Origin, cookie, referrer, CSP and keyboard behavior.
const assert = require("node:assert/strict");
const { chromium } = require("playwright");
const [assistant, mode] = process.argv.slice(2);
const url = require("node:fs").readFileSync(0, "utf8");
const { origin } = new URL(url);
let stage = "opening Chromium";

async function exercise(browser) {
  const light = assistant === "chatgpt";
  const page = await browser.newPage({
    colorScheme: light ? "light" : "dark", reducedMotion: "reduce",
    viewport: {width: light ? 375 : 1024, height: 750},
  });
  page.setDefaultTimeout(4000);
  const requests = [];
  let releaseCheck;
  const pendingCheck = new Promise(resolve => { releaseCheck = resolve; });
  let violations = 0;
  page.on("pageerror", () => violations++);
  page.on("console", msg => { if (/Content Security Policy/i.test(msg.text())) violations++; });
  await page.route("**/*", async route => {
    const request = route.request();
    const target = new URL(request.url());
    if (target.origin !== origin) {
      violations++;
      return route.abort();
    }
    requests.push(request);
    if (target.pathname.endsWith("/checks") && requests.filter(r => r.url().endsWith("/checks")).length === 1) {
      await pendingCheck;
      return route.fulfill({status: 503, json: {code: "unavailable", next_action: "retry"}});
    }
    return route.continue();
  });
  const button = name => page.getByRole("button", {name, exact: true});
  const key = value => page.keyboard.press(value);
  stage = "exchanging the launch fragment";
  await page.goto(url);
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
  stage = "checking live access is disabled";
  assert(await page.getByRole("radio", {name: /Live access/}).isDisabled());
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  if (mode === "live") {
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
    assert(!request.headers().referer);
    if (request.method() !== "GET") assert(request.headers().origin === origin);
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
