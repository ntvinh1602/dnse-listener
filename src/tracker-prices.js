const RETRY_DELAYS_MS = [250, 750]
const ALERT_COOLDOWN_MS = 30 * 60 * 1000

export function toTrackerPrice(bar, resolution) {
  const symbol = String(bar.symbol ?? "").trim().toUpperCase()
  const isBenchmark = bar.type === "INDEX" && symbol === "VNINDEX" && resolution === "1D"
  const isStock = bar.type === "STOCK" && ["1", "1D"].includes(resolution)
  if (!isBenchmark && !isStock) return null

  const close = Number(bar.close)
  const barTime = Number(bar.time)
  if (!symbol || !Number.isFinite(close) || close <= 0
    || !Number.isSafeInteger(barTime) || barTime <= 0) {
    throw new Error("Invalid DNSE stock bar")
  }

  return {
    p_symbol: symbol,
    p_bar_at: new Date(barTime * 1000).toISOString(),
    // DNSE stock candles quote thousands of VND. The tracker stores VND.
    p_close_vnd: isBenchmark ? close : Math.round(close * 1000),
    p_resolution: resolution,
  }
}

export function createTrackerPriceSink({ url, key, logger, notify }) {
  if (!url || !key) return null

  const headers = { apikey: key, "Content-Type": "application/json" }
  if (!key.startsWith("sb_secret_")) {
    headers.Authorization = `Bearer ${key}`
  }
  let lastAlertAt = 0

  async function request(rpc, body) {
    return fetch(`${url}/rest/v1/rpc/${rpc}`, {
      method: "POST",
      headers,
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(10000),
    })
  }

  async function fetchSymbols() {
    const response = await request("dnse_price_symbols", {})
    if (!response.ok) {
      throw new Error(`Tracker symbols request returned HTTP ${response.status}`)
    }
    const symbols = await response.json()
    if (!Array.isArray(symbols) || symbols.some((symbol) => typeof symbol !== "string")) {
      throw new Error("Tracker symbols response must be a list of tickers")
    }
    return symbols
  }

  async function upsert(bar, resolution) {
    let row
    try {
      row = toTrackerPrice(bar, resolution)
    } catch (error) {
      logger.error("tracker_price.invalid_bar", error)
      return
    }
    if (!row) return

    let failure
    for (let attempt = 0; attempt <= RETRY_DELAYS_MS.length; attempt += 1) {
      try {
        const response = await request("ingest_dnse_price", row)
        if (response.ok) {
          if (await response.json()) {
            const log = resolution === "1D" ? logger.info : logger.debug
            log("tracker_price.updated", { symbol: row.p_symbol, resolution, bar_at: row.p_bar_at })
          }
          return
        }
        failure = `HTTP ${response.status}`
        if (response.status < 500 && response.status !== 429) break
      } catch (error) {
        failure = error instanceof Error ? error.message : String(error)
      }

      if (attempt < RETRY_DELAYS_MS.length) {
        await new Promise((resolve) => setTimeout(resolve, RETRY_DELAYS_MS[attempt]))
      }
    }
    logger.error("tracker_price.write_failed", { symbol: row.p_symbol, resolution, error: failure })
    if (Date.now() - lastAlertAt > ALERT_COOLDOWN_MS) {
      lastAlertAt = Date.now()
      void notify(`[DNSE] Tracker price write failed for ${row.p_symbol} (${resolution}): ${failure}`)
    }
  }

  return { fetchSymbols, upsert }
}
