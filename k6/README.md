# k6 webhook load

Run from the repo root with `rpe-ingest` and `rpe-detection` up. Install: `brew install k6`.

```bash
read -rs "WEBHOOK_SECRET?secret: "; export WEBHOOK_SECRET   # zsh; value from .env
k6 run -e RATE=5 -e DURATION=30s k6/webhook-load.js        # smoke
```

| Variable     | Default                                   | Meaning                                  |
|--------------|-------------------------------------------|------------------------------------------|
| `TARGET_URL` | `http://localhost:8084/webhooks/razorpay` | Webhook endpoint                         |
| `RATE`       | `20`                                      | Unique events per second                 |
| `DURATION`   | `1m`                                      | Test length                              |
| `ACCOUNTS`   | `200`                                     | Accounts the load is spread over         |
| `RUN_ID`     | generated                                 | Prefix of event, payment and account IDs |

Each run writes expected counts to `k6/results/<runId>.json` (not committed). A pass here covers HTTP
acceptance only; publish and consumption are verified separately. Local latency is not a performance claim.
