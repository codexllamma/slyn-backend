# Next.js OMS Integration Guide (`https://slynn.vercel.app`)

Drop-in server-side integration between your Next.js App Router OMS (`slynn.vercel.app`) and `slyn-sync`.

## 1. Copy Files Into Your Next.js Repo
Copy both files from `integrations/nextjs/` into your Next.js repository (for example `src/lib/slyn-sync/`):
- `slynSyncClient.ts` — typed HTTP client with `crypto.randomUUID()` idempotency keys, `AbortController` timeouts, and exponential backoff retries.
- `actions.ts` — Next.js `"use server"` actions (`recordOfflineSale`, `adjustStockManual`, `syncNow`, `bootstrapCatalog`, `fetchSyncedInventory`).

## 2. Vercel Environment Variable Checklist
Configure these **server-only** environment variables in **Vercel Project Settings -> Environment Variables** (do **NOT** prefix `SLYN_SYNC_API_KEY` with `NEXT_PUBLIC_`):

| Variable | Example Value | Scope |
| :--- | :--- | :--- |
| `SLYN_SYNC_URL` | `https://sync.yourdomain.com` | Production, Preview |
| `SLYN_SYNC_API_KEY` | `<exact OMS_API_KEY from Oracle VM .env>` | Production, Preview (Encrypted) |

For local development (`.env.local` in your Next.js repo):
```env
SLYN_SYNC_URL=http://127.0.0.1:8085
SLYN_SYNC_API_KEY=local-dev-oms-key
```

## 3. Usage Examples

### Server Component (Inventory Dashboard)
```tsx
import { fetchSyncedInventory } from "@/lib/slyn-sync/actions";

export default async function InventoryPage() {
  const items = await fetchSyncedInventory();
  return (
    <ul>
      {items.map((item) => (
        <li key={item.product_id}>
          {item.norm_sku}: {item.stock} ({item.channels.MEESHO?.sync_status ?? "UNMAPPED"})
        </li>
      ))}
    </ul>
  );
}
```

### Client Component (POS Sale & Manual Sync Button)
```tsx
"use client";

import { recordOfflineSale, syncNow, bootstrapCatalog } from "@/lib/slyn-sync/actions";

export function PosSaleButton({ productId }: { productId: string }) {
  async function handleSale() {
    // Pass a stable POS receipt/order ID if available so retries are 100% idempotent
    const res = await recordOfflineSale(productId, 1);
    console.log("Updated stock:", res.stock, "replayed:", res.replayed);
  }

  return (
    <div className="flex gap-2">
      <button onClick={handleSale}>Record POS Sale (-1)</button>
      <button onClick={() => syncNow()}>Sync Now</button>
      <button onClick={() => bootstrapCatalog()}>Bootstrap Meesho Catalog</button>
    </div>
  );
}
```

## 4. Security Notes
- Always call `slyn-sync` through Server Actions (`actions.ts`) or Route Handlers so `SLYN_SYNC_API_KEY` never reaches the browser bundle.
- `slyn-sync` enforces CORS for `https://slynn.vercel.app` and `X-API-Key` authentication on all `/api/v1/*` routes.
