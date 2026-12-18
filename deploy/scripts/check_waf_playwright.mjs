import fs from "node:fs";
import { chromium } from "playwright";

const MEESHO_COOKIE_FILE =
  process.env.MEESHO_COOKIE_FILE || process.env.COOKIE_FILE || "/app/data/meesho_cookies.json";
const FLIPKART_COOKIE_FILE =
  process.env.FLIPKART_COOKIE_FILE || "/app/data/flipkart_cookies.json";

function loadCookies(filePath, defaultDomain) {
  if (!fs.existsSync(filePath)) {
    console.warn(`[WARN] Cookie file not found: ${filePath}`);
    return [];
  }
  const raw = JSON.parse(fs.readFileSync(filePath, "utf8"));
  if (!Array.isArray(raw)) return [];
  return raw
    .filter((c) => c && c.name && typeof c.value === "string")
    .map((c) => ({
      name: c.name,
      value: c.value,
      domain: c.domain || defaultDomain,
      path: c.path || "/",
      httpOnly: Boolean(c.httpOnly),
      secure: c.secure !== undefined ? Boolean(c.secure) : true,
    }));
}

async function checkMeesho(browser) {
  const cookies = loadCookies(MEESHO_COOKIE_FILE, ".meesho.com");
  const context = await browser.newContext({
    userAgent:
      "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
  });
  if (cookies.length > 0) {
    await context.addCookies(cookies);
  }
  const page = await context.newPage();
  try {
    console.log(`[MEESHO] Navigating to https://supplier.meesho.com/panel/v3/new/root/home (cookies=${cookies.length})`);
    await page.goto("https://supplier.meesho.com/panel/v3/new/root/home", {
      waitUntil: "domcontentloaded",
      timeout: 30000,
    });
    const result = await page.evaluate(async () => {
      const res = await fetch("/api/fulfillment/orders", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ limit: 1, status: 1, type: "pending" }),
      });
      const text = await res.text();
      return { status: res.status, body: text.slice(0, 200) };
    });
    console.log(`[MEESHO] POST /api/fulfillment/orders -> HTTP ${result.status}`);
    console.log(`[MEESHO] Body (first 200 chars): ${JSON.stringify(result.body)}`);
  } catch (err) {
    console.error(`[MEESHO] Error: ${err?.message || err}`);
  } finally {
    await context.close();
  }
}

async function checkFlipkart(browser) {
  const cookies = loadCookies(FLIPKART_COOKIE_FILE, ".flipkart.com");
  const context = await browser.newContext({
    userAgent:
      "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
  });
  if (cookies.length > 0) {
    await context.addCookies(cookies);
  }
  const page = await context.newPage();
  try {
    console.log(`[FLIPKART] Navigating to https://seller.flipkart.com (cookies=${cookies.length})`);
    await page.goto("https://seller.flipkart.com", {
      waitUntil: "domcontentloaded",
      timeout: 30000,
    });
    const csrfCookie = cookies.find((c) => c.name === "XyZ7pQ9rS2T1uV8wA3bC6dE4fG0h");
    const csrfToken = csrfCookie ? csrfCookie.value : "";
    const result = await page.evaluate(async (csrf) => {
      const headers = { "content-type": "application/json" };
      if (csrf) headers["FK-CSRF-TOKEN"] = csrf;
      const res = await fetch("/napi/listing/listingsDataForStates", {
        method: "POST",
        headers,
        body: JSON.stringify({ pageSize: 1 }),
      });
      const text = await res.text();
      return { status: res.status, body: text.slice(0, 200) };
    }, csrfToken);
    console.log(`[FLIPKART] POST /napi/listing/listingsDataForStates -> HTTP ${result.status}`);
    console.log(`[FLIPKART] Body (first 200 chars): ${JSON.stringify(result.body)}`);
  } catch (err) {
    console.error(`[FLIPKART] Error: ${err?.message || err}`);
  } finally {
    await context.close();
  }
}

async function main() {
  const browser = await chromium.launch({
    headless: true,
    args: ["--no-sandbox", "--disable-setuid-sandbox", "--disable-dev-shm-usage"],
  });
  try {
    await checkMeesho(browser);
    await checkFlipkart(browser);
  } finally {
    await browser.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
