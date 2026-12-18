#!/usr/bin/env node
/**
 * Playwright session refresher for supplier.meesho.com.
 * - Loads .env from repo root automatically (zero external npm deps).
 * - Uses launchPersistentContext (non-headless by default) with Akamai-safe flags.
 * - Fast-paths if connect.sid is already present in the persistent profile.
 * - Fills credentials with resilient selectors and polls up to 90s for connect.sid.
 */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

function loadDotEnv() {
  const scriptDir = path.dirname(fileURLToPath(import.meta.url));
  const candidates = [
    path.resolve(scriptDir, "../..", ".env"),
    path.resolve(process.cwd(), ".env"),
  ];
  for (const envPath of candidates) {
    if (!fs.existsSync(envPath)) continue;
    const raw = fs.readFileSync(envPath, "utf8");
    for (const line of raw.split(/\r?\n/)) {
      const trimmed = line.trim();
      if (!trimmed || trimmed.startsWith("#")) continue;
      const idx = trimmed.indexOf("=");
      if (idx <= 0) continue;
      const key = trimmed.slice(0, idx).trim();
      let val = trimmed.slice(idx + 1).trim();
      if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
        val = val.slice(1, -1);
      }
      if (!process.env[key]) {
        process.env[key] = val;
      }
    }
    return envPath;
  }
  return null;
}

function isPlaceholder(v) {
  if (!v || !v.trim()) return true;
  const low = v.trim().toLowerCase();
  return (
    low.includes("change-me") ||
    low.includes("your_") ||
    low.includes("your-") ||
    low.startsWith("<") ||
    low === "example@example.com"
  );
}

const loadedEnvPath = loadDotEnv();
console.error(`[1/4] Loaded .env (${loadedEnvPath || "from process.env"})`);

const COOKIE_FILE = process.env.MEESHO_COOKIE_FILE || process.env.COOKIE_FILE || "/app/data/meesho_cookies.json";
const PROFILE_DIR = process.env.PLAYWRIGHT_PROFILE_DIR || "/app/data/playwright-profile";
const MEESHO_BASE_URL = (process.env.MEESHO_BASE_URL || "https://supplier.meesho.com").replace(/\/$/, "");
const MEESHO_EMAIL = (process.env.MEESHO_EMAIL || "").trim();
const MEESHO_PASSWORD = (process.env.MEESHO_PASSWORD || "").trim();
const HEADLESS = process.env.HEADLESS === "true" || process.env.PLAYWRIGHT_HEADLESS === "true";

function saveMeeshoCookies(cookies) {
  const filtered = cookies
    .filter(
      (c) =>
        c.domain.includes("meesho") ||
        c.name === "connect.sid" ||
        c.name.startsWith("bm_") ||
        c.name === "_abck" ||
        c.name === "ak_bmsc"
    )
    .map((c) => ({ name: c.name, value: c.value }));

  fs.mkdirSync(path.dirname(COOKIE_FILE), { recursive: true });
  fs.writeFileSync(COOKIE_FILE, JSON.stringify(filtered, null, 2), { mode: 0o600 });
  console.error(`[4/4] Saved ${filtered.length} cookies to ${COOKIE_FILE}`);
  console.log(`Wrote ${filtered.length} cookies to ${COOKIE_FILE}`);
}

async function findFirstVisible(page, selectors, timeoutMs = 8000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    for (const sel of selectors) {
      const loc = page.locator(sel).first();
      if ((await loc.count()) > 0 && (await loc.isVisible().catch(() => false))) {
        return loc;
      }
    }
    await new Promise((r) => setTimeout(r, 250));
  }
  return null;
}

async function main() {
  if (isPlaceholder(MEESHO_EMAIL) || isPlaceholder(MEESHO_PASSWORD)) {
    throw new Error(
      "MEESHO_EMAIL or MEESHO_PASSWORD is missing or still set to a placeholder. Please set them in .env or environment variables."
    );
  }

  fs.mkdirSync(path.dirname(COOKIE_FILE), { recursive: true });
  fs.mkdirSync(PROFILE_DIR, { recursive: true });

  const context = await chromium.launchPersistentContext(PROFILE_DIR, {
    executablePath: process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH || undefined,
    headless: HEADLESS,
    args: ["--no-sandbox", "--disable-dev-shm-usage", "--disable-setuid-sandbox", "--disable-blink-features=AutomationControlled"],
    ignoreDefaultArgs: ["--enable-automation"],
    viewport: { width: 1366, height: 768 },
  });

  try {
    const page = context.pages()[0] || (await context.newPage());
    await page.goto(`${MEESHO_BASE_URL}/panel/v3/new/root/login`, {
      waitUntil: "domcontentloaded",
      timeout: 45000,
    });
    await page.waitForLoadState("networkidle", { timeout: 10000 }).catch(() => {});

    // Fast path: persistent profile is already logged in.
    const existingCookies = await context.cookies(MEESHO_BASE_URL);
    if (existingCookies.some((c) => c.name === "connect.sid" && c.value)) {
      console.error("[2/4] Existing valid connect.sid found in persistent profile");
      console.error("[3/4] Skipping login form");
      saveMeeshoCookies(existingCookies);
      return;
    }

    console.error("[2/4] Filling credentials on Meesho login form");
    let emailInput = await findFirstVisible(page, [
      'input[name="emailOrPhone"]',
      'input[name="email"]',
      'input[type="email"]',
      'input[autocomplete="username"]',
      'input[name="username"]',
      'input[type="text"]',
      'input:not([type="password"]):not([type="hidden"])',
    ]);
    if (!emailInput) {
      const byLabel = page.getByLabel(/email|mobile/i).first();
      if ((await byLabel.count()) > 0) {
        emailInput = byLabel;
      }
    }
    if (emailInput) {
      await emailInput.fill(MEESHO_EMAIL);
    }

    const passInput = await findFirstVisible(page, ['input[type="password"]']);
    if (passInput) {
      await passInput.fill(MEESHO_PASSWORD);
    }

    const submitBtn = await findFirstVisible(
      page,
      [
        'button[type="submit"]',
        'button:has-text("Log in")',
        'button:has-text("Login")',
        'button:has-text("Sign in")',
        'button:has-text("Continue")',
      ],
      4000
    );
    if (submitBtn) {
      await submitBtn.click();
    } else {
      const regexBtn = page.getByRole("button", { name: /log\s*in|sign\s*in|continue/i }).first();
      if ((await regexBtn.count()) > 0) {
        await regexBtn.click();
      }
    }

    console.error("[3/4] Waiting up to 90s for connect.sid (complete any prompt in the open browser window if shown)");
    const deadline = Date.now() + 90_000;
    while (Date.now() < deadline) {
      const cookies = await context.cookies(MEESHO_BASE_URL);
      if (cookies.some((c) => c.name === "connect.sid" && c.value)) {
        saveMeeshoCookies(cookies);
        return;
      }
      await new Promise((r) => setTimeout(r, 1000));
    }

    throw new Error("Timed out after 90s waiting for Meesho connect.sid cookie.");
  } finally {
    await context.close();
  }
}

main().catch((err) => {
  console.error("Failed to refresh Meesho session:", err?.message || err);
  process.exit(1);
});
