"use client";

import { useEffect, useState } from "react";

export type LoadState<T> =
  | { status: "loading" }
  | { status: "ok"; data: T }
  | { status: "error"; message: string };

/**
 * Fetches JSON from one of the dashboard's API routes.
 * With `refreshMs`, it fetches again on that interval so new data written by
 * the Spark stream appears without reloading the page.
 * Pass `null` as the URL to wait (for example, until a day is selected).
 */
export function useJson<T>(url: string | null, refreshMs?: number): LoadState<T> {
  // Each result remembers which URL it belongs to. When the URL changes
  // (another day is selected), the old result no longer matches and the
  // hook reports "loading" until the new response arrives.
  const [result, setResult] = useState<{ url: string; state: LoadState<T> } | null>(null);

  useEffect(() => {
    if (url === null) return;
    let cancelled = false;
    let controller = new AbortController();

    async function load() {
      controller.abort(); // drop a slower request that is still running
      controller = new AbortController();
      try {
        const response = await fetch(url!, { signal: controller.signal, cache: "no-store" });
        const body = await response.json();
        if (cancelled) return;
        setResult({
          url: url!,
          state: response.ok
            ? { status: "ok", data: body as T }
            : { status: "error", message: body.error ?? `Request failed (${response.status})` },
        });
      } catch (error) {
        if (cancelled || (error instanceof DOMException && error.name === "AbortError")) return;
        setResult({ url: url!, state: { status: "error", message: "Cannot reach the dashboard server" } });
      }
    }

    load();
    const timer = refreshMs ? setInterval(load, refreshMs) : undefined;

    return () => {
      cancelled = true;
      controller.abort();
      if (timer) clearInterval(timer);
    };
  }, [url, refreshMs]);

  return result !== null && result.url === url ? result.state : { status: "loading" };
}
