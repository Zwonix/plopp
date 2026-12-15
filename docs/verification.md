# Primary-Source Verification Checklist

Manual verification checklist for claims discovered by the agent during setup. The human researcher must verify each item directly from the primary source before relying on them in analysis. **Leave boxes unchecked until personally verified.**

---

## 1. Resolution Source & 60s TWAP Definition (3 Live Markets)

Confirm the exact resolution rules text on Polymarket and the Chainlink Data Streams feed definition (`https://data.chain.link/streams/btc-usd-twap-60s-streams`), specifically verifying how the start-of-window and end-of-window 60-second TWAP values are computed and whether `Up` resolves on `end >= start` or `end > start`.

- [ ] **Live Market 1 (`btc-updown-15m-...`)**: Rules text read and Chainlink 60s TWAP definition confirmed.
  - Market Slug / Question: ``
  - Verified by: ``
  - Date (UTC): ``
  - Source URL: ``

- [ ] **Live Market 2 (`btc-updown-15m-...`)**: Rules text read and Chainlink 60s TWAP definition confirmed.
  - Market Slug / Question: ``
  - Verified by: ``
  - Date (UTC): ``
  - Source URL: ``

- [ ] **Live Market 3 (`btc-updown-15m-...`)**: Rules text read and Chainlink 60s TWAP definition confirmed.
  - Market Slug / Question: ``
  - Verified by: ``
  - Date (UTC): ``
  - Source URL: ``

- [ ] **Chainlink Data Streams Feed Specification**: Confirmed whether the 60s TWAP stream is publicly accessible or requires an authenticated/commercial subscription (and whether recorded spot/oracle feeds are direct or proxy).
  - Verified by: ``
  - Date (UTC): ``
  - Source URL: ``

---

## 2. Fee Formula & Current Parameters

Confirm Polymarket's official fee schedule formula, rounding rules, maker fee/rebate mechanics, and live `feeSchedule` / `/fee-rate` API values for 5m/15m crypto markets (`rate`, `exponent`, `takerOnly`, `rebateRate`, `base_fee`).

- [ ] **Official Fee Formula & Rounding**: Verified exact taker fee equation (e.g. `shares * rate * p * (1 - p)^exponent` or equivalent in official docs) and whether fees are charged in USDC or shares.
  - Verified by: ``
  - Date (UTC): ``
  - Source URL: ``

- [ ] **Live API Fee Parameters (`btc-updown-15m` / `5m`)**: Confirmed current `feeSchedule` and `/fee-rate` `base_fee` match official documentation.
  - Verified by: ``
  - Date (UTC): ``
  - Source URL: ``

- [ ] **Maker Fee & Rebate Terms**: Confirmed 0% maker fee and whether maker rebates are excluded from base-case profitability per pre-registration.
  - Verified by: ``
  - Date (UTC): ``
  - Source URL: ``

---

## 3. Geoblock & Swedish Terms of Service Status

Confirm directly from Polymarket's official Terms of Service and Geographic Restrictions documentation that Sweden is not a restricted jurisdiction and that public read-only market-data access complies with ToS.

- [ ] **Official Polymarket Terms of Service / Restricted Jurisdictions**: Checked current restricted countries list and confirmed Sweden's status.
  - Verified by: ``
  - Date (UTC): ``
  - Source URL: ``

- [ ] **Live Geoblock Check (`https://polymarket.com/api/geoblock`)**: Confirmed `blocked: false` from local/VPS IP without VPN/proxy circumvention.
  - Verified by: ``
  - Date (UTC): ``
  - Source URL: ``

---

## 4. Pre-Registration Freeze Confirmation

- [ ] **Pre-Registration Tag Verified**: Confirmed `git rev-parse prereg-v1.1` matches Amendment 1 prior to running any analysis on `data/`.
  - Verified by: ``
  - Date (UTC): ``
  - Source URL / Commit Hash: ``
