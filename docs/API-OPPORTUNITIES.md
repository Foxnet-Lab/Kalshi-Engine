# Kalshi API — Underutilized Capabilities (Roadmap)

Reviewed against `specs/openapi.yaml`, `specs/asyncapi.yaml`, and live Demo
behavior on 2026-12-15. These are NOT bugs in the current code — they are
exchange capabilities the engine should adopt as the write/streaming planes
land (M1/M4). Concrete go-fix items from the same review are already applied
in `code/` (see commit; §1 of the review).

| # | Capability | Endpoint(s) / mechanism | Why it matters | Phase |
|---|---|---|---|---|
| 1 | **Exchange-enforced risk backstops** | `POST /portfolio/order_groups/create` (rolling 15 s matched-contract limit enforced inside the matching engine); `cancel_order_on_pause: true` on orders; native TP/SL `POST /portfolio/events/orders/with_exit_trigger` + `PUT /portfolio/positions/{ticker}/exit_trigger` | The matching-engine limit is a **hardware-speed backstop against multi-process stacking** — the exact NOAKAMARA incident class — independent of our Go RiskState; `cancel_order_on_pause` protects resting orders across Thu 3–5 AM ET maintenance and unscheduled pauses; native exit triggers replace client-side `DecideExit` sweeps | M4 (write plane) |
| 2 | **Binary SBE WebSockets** | negotiate `Sec-WebSocket-Protocol: kalshi.predictions.sbe.v1` (24 templates in `kalshi-predictions-sbe-v1.xml`) | Compact little-endian frames for `orderbook_delta`, `trade`, `ticker`, `fill`, `user_orders`, `market_positions`, `order_group_updates` — cuts parse latency + GC across the 500-market hot set vs JSON | M1 (book hub) |
| 3 | **`use_yes_price: true`** | WS `subscribe` param on `orderbook_delta` | Returns NO-side deltas on the unified YES-leg price scale natively — eliminates manual `1 − no_bid` conversions in `Book` | M1 (book hub) |
| 4 | **Real-time private/lifecycle channels** | `market_positions`, `market_lifecycle_v2` (+ `communications`, `order_group_updates`) on the main/user WS | Replaces REST polling of `/portfolio/positions` + `/portfolio/settlements`; instant `deactivated`/`activated` (activated cancels resting orders)/`determined`/`settled` events → kills polling token spend, speeds settle-alarm | M1 (WS hub) / M4 (settle) |
| 5 | **Weather index & live data** | `GET /live_data/weather/{city}` + `.../calibrations`; `GET /live_data/milestone/{id}/game_stats`; `GET /live_data/events/{event_ticker}` | Kalshi's canonical minute-resolution city temperature index actually settles the hourly temperature markets — better than Open-Meteo for those; play-by-play stats feed sports props (deep researcher) | M2 (research feeds) |
| 6 | **Exchange sharding + historical API** | `exchange_index` on single orders (isolates per-shard Write budgets); `GET /historical/cutoff` + `GET /historical/markets` + `GET /historical/trades` | Omitting `exchange_index` bills every shard's Write bucket; the historical endpoints give `qpu-worker/` and the memory plane deep archived settled markets/trades instead of live-only | M2b (memory) / M4 (orders) |

**Adoption order (ties to the spec's phasing):** #3 + #4 ride in with the M1 WS
book hub; #6 lands with orders (M4) and memory (M2b); #2 is a fast-follow on the
hub once JSON streaming is proven; #1 is the single highest-value write-plane
addition (matching-engine risk backstop) — schedule it first in M4; #5 plugs into
the deep researcher in M2.