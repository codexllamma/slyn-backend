#!/usr/bin/env node
/**
 * Playwright + Gmail IMAP OTP session refresher for https://seller.flipkart.com.
 * - Loads .env from repo root automatically (zero external npm deps).
 * - Uses launchPersistentContext (non-headless by default) with Akamai-safe flags.
 * - Fast-paths if CSRF cookie XyZ7pQ9rS2T1uV8wA3bC6dE4fG0h is already present.
 * - Opens the top-right Login modal and scopes all form selectors strictly inside that modal
 *   (never touching the landing page footer Help form).
 * - Decodes plain-text / base64 Gmail IMAP OTP emails from noreply@rmo.flipkart.com.
 * - Polls up to 90s for the CSRF cookie so manual completion works if a CAPTCHA appears.
 */
import fs from "node:fs";
import path from "node:path";
import tls from "node:tls";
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

const COOKIE_FILE = process.env.FLIPKART_COOKIE_FILE || "/app/data/flipkart_cookies.json";
const PROFILE_DIR = process.env.FLIPKART_PLAYWRIGHT_PROFILE_DIR || "/app/data/playwright-profile-flipkart";
const FLIPKART_BASE_URL = (process.env.FLIPKART_BASE_URL || "https://seller.flipkart.com").replace(/\/$/, "");
const FLIPKART_EMAIL = (process.env.FLIPKART_EMAIL || "").trim();
const FLIPKART_PASSWORD = (process.env.FLIPKART_PASSWORD || "").trim();
const IMAP_HOST = process.env.IMAP_HOST || "imap.gmail.com";
const IMAP_PORT = Number(process.env.IMAP_PORT || "993");
const IMAP_USER = (process.env.IMAP_USER || "").trim();
const IMAP_PASS = (process.env.IMAP_PASS || "").trim();
const HEADLESS = process.env.HEADLESS === "true" || process.env.PLAYWRIGHT_HEADLESS === "true";
const CSRF_COOKIE = "XyZ7pQ9rS2T1uV8wA3bC6dE4fG0h";

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function saveFlipkartCookies(cookies) {
  const filtered = cookies
    .filter((c) => c.domain.includes("flipkart") || c.name === CSRF_COOKIE)
    .map((c) => ({ name: c.name, value: c.value }));

  fs.mkdirSync(path.dirname(COOKIE_FILE), { recursive: true });
  fs.writeFileSync(COOKIE_FILE, JSON.stringify(filtered, null, 2), { mode: 0o600 });
  console.error(`[4/4] Saved ${filtered.length} Flipkart cookies to ${COOKIE_FILE}`);
  console.log(`Wrote ${filtered.length} Flipkart cookies to ${COOKIE_FILE}`);
}

async function findFirstVisible(root, selectors, timeoutMs = 8000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    for (const sel of selectors) {
      const loc = root.locator(sel).first();
      if ((await loc.count()) > 0 && (await loc.isVisible().catch(() => false))) {
        return loc;
      }
    }
    await sleep(250);
  }
  return null;
}

/**
 * Decodes quoted-printable, base64 MIME blocks, strips <style>/HTML/CSS hex colors,
 * and extracts a 6-digit OTP (preferring one near OTP/code/verification).
 */
function extractOTPFromRawBody(raw) {
  const decodeQP = (s) =>
    s
      .replace(/=\r?\n/g, "")
      .replace(/=([0-9A-Fa-f]{2})/g, (_, hex) => String.fromCharCode(parseInt(hex, 16)));

  const candidates = [raw, decodeQP(raw)];

  // Decode any base64-encoded MIME blocks
  const b64Blocks = raw.match(/[A-Za-z0-9+/=\r\n]{40,}/g) || [];
  for (const blk of b64Blocks) {
    const cleaned = blk.replace(/\s+/g, "");
    if (cleaned.length % 4 === 0) {
      try {
        const decoded = Buffer.from(cleaned, "base64").toString("utf8");
        if (decoded && /[\x20-\x7E]{10,}/.test(decoded)) {
          candidates.push(decoded);
        }
      } catch {}
    }
  }

  const stripToPlainText = (text) =>
    text
      .replace(/<head[\s\S]*?<\/head>/gi, " ")
      .replace(/<style[\s\S]*?<\/style>/gi, " ")
      .replace(/<script[\s\S]*?<\/script>/gi, " ")
      .replace(/#[0-9a-fA-F]{3,8}\b/g, " ")
      .replace(/<[^>]+>/g, " ")
      .replace(/\s+/g, " ");

  for (const text of candidates) {
    const cleaned = stripToPlainText(text);
    const contextual = cleaned.match(/(?:otp|verification\s*code|one\s*time\s*password|code)[^\d]{0,40}(\d{6})\b/i);
    if (contextual) return contextual[1];
  }

  for (const text of candidates) {
    const cleaned = stripToPlainText(text);
    const standalone = cleaned.match(/(?<![#0-9a-fA-F])\b(\d{6})\b(?![0-9a-fA-F])/);
    if (standalone) return standalone[1];
  }
  return null;
}

function imapSession(fn) {
  return new Promise((resolve, reject) => {
    const socket = tls.connect({ host: IMAP_HOST, port: IMAP_PORT, servername: IMAP_HOST });
    socket.setEncoding("utf8");
    let buffer = "";
    let tagCounter = 0;
    let pending = null;
    let greeted = false;
    let closed = false;

    const cleanup = (err, val) => {
      if (closed) return;
      closed = true;
      try {
        socket.end("z99 LOGOUT\r\n");
      } catch {}
      socket.destroy();
      if (err) reject(err);
      else resolve(val);
    };

    const timer = setTimeout(() => cleanup(new Error("IMAP session timeout")), 15000);

    const sendCmd = (cmd) =>
      new Promise((res, rej) => {
        const tag = `a${++tagCounter}`;
        pending = { tag, res, rej };
        buffer = "";
        socket.write(`${tag} ${cmd}\r\n`);
      });

    socket.on("error", (err) => {
      clearTimeout(timer);
      cleanup(err);
    });

    socket.on("data", (chunk) => {
      buffer += chunk;
      if (!greeted) {
        if (buffer.includes("\r\n")) {
          greeted = true;
          buffer = "";
          fn(sendCmd)
            .then((val) => {
              clearTimeout(timer);
              cleanup(null, val);
            })
            .catch((err) => {
              clearTimeout(timer);
              cleanup(err);
            });
        }
        return;
      }
      if (pending) {
        const okRe = new RegExp(`^${pending.tag} OK`, "m");
        const failRe = new RegExp(`^${pending.tag} (NO|BAD)`, "m");
        if (okRe.test(buffer)) {
          const p = pending;
          const out = buffer;
          pending = null;
          buffer = "";
          p.res(out);
        } else if (failRe.test(buffer)) {
          const p = pending;
          const out = buffer;
          pending = null;
          buffer = "";
          p.rej(new Error(`IMAP command failed: ${out.trim()}`));
        }
      }
    });
  });
}

async function getImapBaselineMaxUid() {
  if (!IMAP_USER || !IMAP_PASS) return 0;
  return imapSession(async (cmd) => {
    await cmd(`LOGIN "${IMAP_USER.replace(/"/g, '\\"')}" "${IMAP_PASS.replace(/"/g, '\\"')}"`);
    const sel = await cmd("SELECT INBOX");
    const uidNextMatch = sel.match(/\[UIDNEXT (\d+)\]/i);
    if (uidNextMatch) {
      return Math.max(0, Number(uidNextMatch[1]) - 1);
    }
    const searchRes = await cmd("UID SEARCH ALL");
    const m = searchRes.match(/\* SEARCH ([0-9 ]+)/);
    if (!m) return 0;
    const uids = m[1]
      .trim()
      .split(/\s+/)
      .map(Number)
      .filter((n) => Number.isFinite(n) && n > 0);
    return uids.length > 0 ? Math.max(...uids) : 0;
  });
}

async function fetchLatestFlipkartOTP(baselineMaxUid, timeoutMs = 60000) {
  if (!IMAP_USER || !IMAP_PASS) {
    return null;
  }
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const otp = await imapSession(async (cmd) => {
        await cmd(`LOGIN "${IMAP_USER.replace(/"/g, '\\"')}" "${IMAP_PASS.replace(/"/g, '\\"')}"`);
        await cmd("SELECT INBOX");
        const searchRes = await cmd(`UID SEARCH UID ${baselineMaxUid + 1}:*`);
        const m = searchRes.match(/\* SEARCH ([0-9 ]+)/);
        if (!m) return null;
        const uids = m[1]
          .trim()
          .split(/\s+/)
          .map(Number)
          .filter((u) => Number.isFinite(u) && u > baselineMaxUid)
          .sort((a, b) => b - a);

        for (const uid of uids) {
          const hdr = await cmd(`UID FETCH ${uid} (BODY.PEEK[HEADER.FIELDS (FROM SUBJECT DATE)])`);
          const from = (hdr.match(/^From:\s*(.+)$/im)?.[1] || "").trim();
          const subject = (hdr.match(/^Subject:\s*(.+)$/im)?.[1] || "").trim();
          const date = (hdr.match(/^Date:\s*(.+)$/im)?.[1] || "").trim();

          if (!/flipkart|rmo\.flipkart\.com|otp/i.test(`${from} ${subject}`)) {
            continue;
          }
          const bodyRes = await cmd(`UID FETCH ${uid} (BODY.PEEK[TEXT])`);
          const otpVal = extractOTPFromRawBody(bodyRes);
          if (otpVal) {
            console.error(`[IMAP] UID=${uid} Subject="${subject}" -> Extracted OTP=${otpVal}`);
            return otpVal;
          }
        }
        return null;
      });
      if (otp) return otp;
    } catch (err) {
      console.error("[imap] poll error:", err?.message || err);
    }
    await sleep(2000);
  }
  return null;
}

async function main() {
  if (isPlaceholder(FLIPKART_EMAIL) || isPlaceholder(FLIPKART_PASSWORD)) {
    throw new Error(
      "FLIPKART_EMAIL or FLIPKART_PASSWORD is missing or still set to a placeholder. Please set them in .env or environment variables."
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
    await page.goto(`${FLIPKART_BASE_URL}/`, {
      waitUntil: "domcontentloaded",
      timeout: 45000,
    });
    await page.waitForLoadState("networkidle", { timeout: 10000 }).catch(() => {});

    // Fast path: persistent profile is already logged in.
    const existingCookies = await context.cookies(FLIPKART_BASE_URL);
    if (
      existingCookies.some((c) => c.name === CSRF_COOKIE && c.value) ||
      (page.url().includes("/index.html#dashboard") && existingCookies.length > 0)
    ) {
      console.error(`[2/4] Existing valid Flipkart session found in persistent profile`);
      console.error("[3/4] Skipping login modal");
      saveFlipkartCookies(existingCookies);
      return;
    }

    // 1. Open the top-right Login modal (never touch landing page footer Help form).
    console.error("[2/4] Opening top-right Login modal and filling credentials");
    let loginTrigger = await findFirstVisible(
      page,
      ['header button:has-text("Login")', 'nav button:has-text("Login")'],
      6000
    );
    if (!loginTrigger) {
      const roleBtn = page.getByRole("button", { name: /^login$/i }).first();
      if ((await roleBtn.count()) > 0 && (await roleBtn.isVisible().catch(() => false))) {
        loginTrigger = roleBtn;
      }
    }
    if (loginTrigger) {
      await loginTrigger.click();
      await sleep(800);
    }

    // 2. Locate the login popup's username/email input (excluding footer) and scope to its container.
    let emailInput = await findFirstVisible(
      page,
      [
        'input[name="username"]:not(footer input)',
        'input[name="email"]:not(footer input)',
        'input[type="email"]:not(footer input)',
        'input[placeholder*="Username" i]:not(footer input)',
        'input[placeholder*="Email" i]:not(footer input)',
        'input[placeholder*="Phone" i]:not(footer input)',
        'input[placeholder*="Mobile" i]:not(footer input)',
        'input:not(footer input):not([type="password"]):not([type="hidden"])',
      ],
      8000
    );
    if (!emailInput) {
      const byPh = page.getByPlaceholder(/username|email|phone|mobile/i).first();
      if ((await byPh.count()) > 0 && (await byPh.isVisible().catch(() => false))) {
        emailInput = byPh;
      }
    }

    if (emailInput) {
      const popupContainer = emailInput.locator("xpath=ancestor::div[.//button][1]");
      await emailInput.fill(FLIPKART_EMAIL);

      const nextBtn =
        (await findFirstVisible(
          popupContainer,
          ['button:has-text("Next")', 'button:has-text("Continue")', 'button[type="submit"]'],
          4000
        )) ||
        (await findFirstVisible(
          page,
          ['button:has-text("Next"):not(footer button)', 'button:has-text("Continue"):not(footer button)'],
          3000
        ));
      if (nextBtn) {
        await nextBtn.click();
        await sleep(1200);
      }
    }

    let baselineMaxUid = 0;
    const passInput = await findFirstVisible(page, ['input[type="password"]:not(footer input)'], 8000);
    if (passInput) {
      await passInput.fill(FLIPKART_PASSWORD);

      if (IMAP_USER && IMAP_PASS) {
        try {
          baselineMaxUid = await getImapBaselineMaxUid();
          console.error(`[IMAP] Snapshot baselineMaxUid=${baselineMaxUid} before final Login click`);
        } catch (err) {
          console.error("[IMAP] baseline UID snapshot warning:", err?.message || err);
        }
      }

      let submitBtn = null;
      let submitText = "";
      for (let depth = 1; depth <= 5 && !submitBtn; depth++) {
        const container = passInput.locator(`xpath=ancestor::div[${depth}]`);
        const buttons = container.locator("button:visible");
        const count = await buttons.count();
        for (let i = 0; i < count; i++) {
          const btn = buttons.nth(i);
          const txt = ((await btn.textContent().catch(() => "")) || "").trim();
          if (/log\s*in|continue|verify/i.test(txt) && !/next|forgot|resend|send\s*query/i.test(txt)) {
            submitBtn = btn;
            submitText = txt;
            break;
          }
        }
      }

      if (submitBtn) {
        console.error(`[2/4] Clicking modal submit button: "${submitText}"`);
        await submitBtn.click();
      } else {
        console.error("[2/4] Warning: no matching modal submit button found near password input");
      }
      await page.waitForLoadState("networkidle", { timeout: 15000 }).catch(() => {});
    }

    // 3. If the popup asks for a 6-digit email OTP, poll IMAP and fill single or 6-box inputs (excluding footer).
    const singleOtpInput = await findFirstVisible(
      page,
      [
        'input[name="otp"]:not(footer input)',
        'input[placeholder*="OTP" i]:not(footer input)',
        'input[maxlength="6"]:not(footer input)',
      ],
      4000
    );
    const sixBoxInputs = page.locator('input[maxlength="1"]:not(footer input)');
    const hasSixBoxes = (await sixBoxInputs.count()) >= 6;

    if ((singleOtpInput || hasSixBoxes) && IMAP_USER && IMAP_PASS) {
      console.error(`[2.5/4] OTP prompt detected; polling IMAP for new email with UID > ${baselineMaxUid}`);
      const otp = await fetchLatestFlipkartOTP(baselineMaxUid, 60000);
      if (otp) {
        const otpAnchor = singleOtpInput || sixBoxInputs.first();
        const otpContainer = otpAnchor.locator("xpath=ancestor::div[.//button][1]");
        if (singleOtpInput) {
          await singleOtpInput.fill(otp);
        } else if (hasSixBoxes) {
          for (let i = 0; i < 6; i++) {
            await sixBoxInputs.nth(i).fill(otp[i]);
          }
        }
        const verifyBtn =
          (await findFirstVisible(
            otpContainer,
            ['button[type="submit"]', 'button:has-text("Verify")', 'button:has-text("Submit")', 'button:has-text("Login")'],
            4000
          )) ||
          (await findFirstVisible(
            page,
            ['button:has-text("Verify"):not(footer button)', 'button:has-text("Submit"):not(footer button)'],
            3000
          ));
        if (verifyBtn) await verifyBtn.click();
      }
    }

    console.error(`[3/4] Waiting up to 90s for ${CSRF_COOKIE} (complete any prompt in the open browser window if shown)`);
    const deadline = Date.now() + 90_000;
    while (Date.now() < deadline) {
      const cookies = await context.cookies(FLIPKART_BASE_URL);
      if (cookies.some((c) => c.name === CSRF_COOKIE && c.value)) {
        saveFlipkartCookies(cookies);
        return;
      }
      await sleep(1000);
    }

    throw new Error(`Timed out after 90s waiting for Flipkart CSRF cookie ${CSRF_COOKIE}.`);
  } finally {
    await context.close();
  }
}

main().catch((err) => {
  console.error("Failed to refresh Flipkart session:", err?.message || err);
  process.exit(1);
});
