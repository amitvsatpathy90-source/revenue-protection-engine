# RPE Actuator Endpoints — Token & Testing Guide

All five RPE services protect their actuator (management) surface with OAuth2 bearer tokens. This guide shows how to
mint a token, read it, put it where it is needed, and what each request should return.

All commands run from the **repo root**.

---

## Quick Start (2 minutes)

```bash
bash deploy/oauth/generate-jwks.sh                      # once: creates the signing key + public key set
TOKEN=$(bash deploy/oauth/mint-jwt.sh --ttl 2592000)    # 30-day token (default is 1 hour)

curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8080/actuator/prometheus                              # expect 401
curl -s -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $TOKEN" http://localhost:8080/actuator/prometheus   # expect 200
```

`401` without a token and `200` with it means auth works. Port 8080 is detection; other ports are in
[Services and Ports](#services-and-ports).

---

## Contents

1. [Files in This Folder](#files-in-this-folder)
2. [Services and Ports](#services-and-ports)
3. [Which Endpoints Need What](#which-endpoints-need-what)
4. [Tokens](#tokens)
    - [Mint](#1-mint-a-token)
    - [Read the token body](#2-read-the-token-body)
    - [Place the token](#3-place-the-token)
5. [What to Expect (Status Codes)](#what-to-expect-status-codes)
6. [Postman Setup](#postman-setup)
7. [Ingest Service](#ingest-service)
8. [Startup Checklist (host-run services)](#startup-checklist-host-run-services)
9. [Token Reference](#token-reference)
10. [Troubleshooting](#troubleshooting)
11. [Notes](#notes)

---

## Files in This Folder

| File                | Purpose                                                                                                 |
|---------------------|---------------------------------------------------------------------------------------------------------|
| `rpe-actuator.json` | Postman collection: actuator endpoints of detection, relay, alert and triage                            |
| `rpe-ingest.json`   | Postman collection: `rpe-ingest-service` signed webhook cases and the management (actuator) auth matrix |

---

## Services and Ports

| Service       | Actuator port | Other port     | Published by compose?               |
|---------------|---------------|----------------|-------------------------------------|
| **detection** | 8080          | -              | yes                                 |
| **triage**    | 8081          | -              | yes                                 |
| **relay**     | 8082          | -              | yes                                 |
| **alert**     | 8083          | -              | yes                                 |
| **ingest**    | 9084          | 8084 (webhook) | webhook only; 9084 is not published |

Ports are not sequential. Use this table, not guesswork.

Host-run start commands:

```bash
mvn -f rpe-detection-service/pom.xml spring-boot:run -Dspring-boot.run.profiles=dev
mvn -f rpe-relay-service/pom.xml spring-boot:run
mvn -f rpe-alert-service/pom.xml spring-boot:run
mvn -f rpe-triage-agent/pom.xml spring-boot:run
```

---

## Which Endpoints Need What

| Endpoint                                             | Requirement                                                |
|------------------------------------------------------|------------------------------------------------------------|
| `GET /actuator/health/liveness`, `/health/readiness` | None (public, for k8s probes)                              |
| `GET /actuator/health`, `/actuator/info`             | Any valid token                                            |
| `GET /actuator/prometheus`                           | Valid token **and** scope `metrics:scrape`                 |
| Anything else (for example `/actuator/env`)          | Valid token needed first; then not exposed (404) or denied |

"Valid token" means: signature checks out against the public key set, `iss` and `aud` match the service config, and
the token has not expired.

---

## Tokens

### 1. Mint a token

```bash
bash deploy/oauth/generate-jwks.sh                                  # once per checkout
TOKEN=$(bash deploy/oauth/mint-jwt.sh --ttl 2592000)                # valid: 30 days, scope metrics:scrape
```

Optional tokens for negative tests (expected results are in the [status table](#what-to-expect-status-codes)):

```bash
WRONG_AUD=$(bash deploy/oauth/mint-jwt.sh --aud other-service)      # wrong audience -> expect 401
NO_SCOPE=$(bash deploy/oauth/mint-jwt.sh --scope other:scope)       # valid token, missing scope -> expect 403
```

The script prints one line: the token (`header.payload.signature`, three parts separated by dots). It is a lab token
signed with `deploy/oauth/keys/private.pem`. Never commit the `keys/` directory.

### 2. Read the token body

A token is just base64url-encoded JSON. Decode the **payload** (part 2) and the **header** (part 1) with this helper.
It works on macOS and Linux (plain `base64 -d` can fail on JWTs because they have no padding):

```bash
jwt() {   # usage: jwt "$TOKEN" [1|2]   (1 = header, 2 = payload, default 2)
  cut -d. -f"${2:-2}" <<<"$1" | python3 -c \
    "import sys,base64,json;s=sys.stdin.read().strip();print(json.dumps(json.loads(base64.urlsafe_b64decode(s+'='*(-len(s)%4))),indent=2))"
}

jwt "$TOKEN"        # payload
jwt "$TOKEN" 1      # header
```

Payload you should see (values differ per run):

```json
{
  "iss": "http://rpe-jwks-stub",
  "sub": "rpe-lab-operator",
  "aud": "rpe-actuator",
  "scope": "metrics:scrape",
  "iat": 1796491888,
  "exp": 1799083888
}
```

Header you should see:

```json
{
  "alg": "RS256",
  "typ": "JWT",
  "kid": "rpe-lab-1"
}
```

How to read it:

| Field   | What to check                                                                               |
|---------|---------------------------------------------------------------------------------------------|
| `iss`   | Must equal `RPE_OAUTH_ISSUER` in `.env` (exact string)                                      |
| `aud`   | Must equal `RPE_OAUTH_AUDIENCE` in `.env` (default `rpe-actuator`)                          |
| `scope` | Must contain `metrics:scrape` for `/actuator/prometheus`                                    |
| `exp`   | Expiry as Unix seconds. Human date: `date -r <exp>` (macOS) or `date -d @<exp>` (Linux)     |
| `kid`   | Must exist in `deploy/oauth/public/jwks.json`; services use it to pick the verification key |

Expiry in one line (macOS):

```bash
date -r "$(jwt "$TOKEN" | python3 -c 'import sys,json;print(json.load(sys.stdin)["exp"])')"
```

### 3. Place the token

| Where you use it | How                                                                                                                        |
|------------------|----------------------------------------------------------------------------------------------------------------------------|
| curl             | `-H "Authorization: Bearer $TOKEN"`                                                                                        |
| Postman          | Collection → **Variables** → paste into **Current value** of `RPE_SCRAPE_JWT` → Save (see [Postman Setup](#postman-setup)) |
| Prometheus       | `.env` → `RPE_PROM_SCRAPE_TOKEN=<token>`, then `docker compose up -d --force-recreate prometheus`                          |

Use a 30-day token for Prometheus; a 1-hour token makes every scrape fail with 401 after an hour.

---

## What to Expect (Status Codes)

Read the number like this:

- **401**: not authenticated. No token, empty `Bearer`, expired, wrong issuer, wrong audience, or bad signature.
- **403**: authenticated, but not allowed. Valid token without the required scope.
- **404**: authenticated, but the endpoint is not exposed.

| Request                                                     | Expected | Why                                                          |
|-------------------------------------------------------------|----------|--------------------------------------------------------------|
| `/actuator/health/readiness`, no token                      | 200      | Public probe                                                 |
| `/actuator/health`, no token                                | 401      | Needs a token                                                |
| `/actuator/health`, valid token                             | 200      | Any valid token                                              |
| `/actuator/prometheus`, no token                            | 401      | Not authenticated                                            |
| `/actuator/prometheus`, `Bearer invalid_token`              | 401      | Signature check fails                                        |
| `/actuator/prometheus`, wrong-audience token                | 401      | Audience rejected                                            |
| `/actuator/prometheus`, **empty** `Bearer` (blank variable) | 401      | Looks like a missing token, **not** a scope failure          |
| `/actuator/prometheus`, valid token without scope           | 403      | Authenticated, scope `metrics:scrape` missing                |
| `/actuator/prometheus`, valid token with scope              | 200      | Prometheus text starting with `# HELP`                       |
| `/actuator/env`, no token                                   | 401      | Authentication runs before routing, even for unexposed paths |
| `/actuator/env`, valid token                                | 404      | Authenticated, endpoint not exposed                          |

> Seeing 401 where this table says 403? The no-scope token variable is almost always empty. Mint `NO_SCOPE` as above
> and paste it in; an empty variable is sent as a blank bearer and returns 401.

Quick check of the whole matrix (host-run or published services, port 8080 shown):

```bash
code() { curl -s -o /dev/null -w '%{http_code}\n' "$@"; }
U=http://localhost:8080/actuator
code $U/health/readiness                                              # 200
code $U/prometheus                                                    # 401
code -H "Authorization: Bearer $WRONG_AUD" $U/prometheus              # 401
code -H "Authorization: Bearer $NO_SCOPE"  $U/prometheus              # 403
code -H "Authorization: Bearer $TOKEN"     $U/prometheus              # 200
code -H "Authorization: Bearer $TOKEN"     $U/env                     # 404
```

---

## Postman Setup

1. **Import**: Import → select `postman/rpe-actuator.json` (and `postman/rpe-ingest.json` for ingest).
2. **Set variables**: click the collection name → **Variables** tab.
3. **Paste tokens into _Current value_**, not _Initial value_. Initial value syncs to Postman's cloud and can leak a
   token; Current value stays local. Click **Save**.

| Variable            | Value                                    | Used for                |
|---------------------|------------------------------------------|-------------------------|
| `RPE_SCRAPE_JWT`    | `$TOKEN` (valid, scope `metrics:scrape`) | All authorized requests |
| `RPE_WRONG_AUD_JWT` | `$WRONG_AUD` (optional)                  | Expect 401              |
| `RPE_NO_SCOPE_JWT`  | `$NO_SCOPE` (optional)                   | Expect 403              |

4. **Verify**: open any request → **Auth** tab. It should show `Bearer {{RPE_SCRAPE_JWT}}`. Send it; you should get 200.

Environment alternative: Settings → Environments → create `RPE Local`, add the same variables, select it in the
top-right dropdown.

Postman coverage note: for detection the collection exercises `health`, `info` and `prometheus`; for relay, alert and
triage it exercises `health` only.

---

## Ingest Service

`rpe-ingest-service` has two ports with two different security models:

| Port | Purpose  | Auth                                                     | Published by compose |
|------|----------|----------------------------------------------------------|----------------------|
| 8084 | Webhook  | HMAC signature (`x-razorpay-signature`), no bearer token | yes                  |
| 9084 | Actuator | Bearer token, same rules as the other services           | **no**               |

### Webhook port (8084)

| Request                                     | Expected |
|---------------------------------------------|----------|
| New signed event                            | 200      |
| Same event again (duplicate)                | 200      |
| Event without `accountId` (stored rejected) | 200      |
| Bad or missing signature                    | 401      |
| Empty body                                  | 400      |
| Body over 64 KB                             | 413      |
| Wrong method (GET)                          | 405      |
| Unknown path                                | 403      |

### Management port (9084)

9084 is not published, so call it from inside the container:

```bash
dc() { docker compose --env-file .env -f deploy/docker-compose.services.yml "$@"; }
m()  { dc exec -T rpe-ingest-service wget -S -O /dev/null "$@" 2>&1 | grep -E 'HTTP/|ERROR'; }

m http://localhost:9084/actuator/health/readiness                                        # 200
m http://localhost:9084/actuator/prometheus                                              # 401
m --header "Authorization: Bearer $TOKEN" http://localhost:9084/actuator/prometheus      # 200
```

The container's `wget` prints `ERROR 401` or `ERROR 403` for failures. Postman's Management folder only works if 9084
is reachable from your machine (port-forward or a temporary `ports:` mapping).

### Ingest Postman variables

| Variable                                | Default                 | Notes                                                                                      |
|-----------------------------------------|-------------------------|--------------------------------------------------------------------------------------------|
| `INGEST_URL`                            | `http://localhost:8084` | Webhook port                                                                               |
| `INGEST_MGMT_URL`                       | `http://localhost:9084` | Needs a port-forward or temporary `ports:` mapping                                         |
| `INGEST_WEBHOOK_SECRET`                 | `whsec_dev`             | Must equal `RAZORPAY_WEBHOOK_SECRET` of the running service                                |
| `RPE_SCRAPE_JWT`                        | empty                   | Valid token, see [Mint](#1-mint-a-token)                                                   |
| `RPE_WRONG_AUD_JWT`, `RPE_NO_SCOPE_JWT` | empty                   | Mint with the commands above; if empty, requests return 401 instead of the intended result |

- Webhook requests sign the exact body in a pre-request script (hex HMAC-SHA256).
- Run **new event** before **duplicate event**: the duplicate reuses its id and bytes.
- Each request asserts its own expected status in its Tests tab.

---

## Startup Checklist (host-run services)

Skip this if you run everything with `docker compose -f deploy/docker-compose.services.yml up -d`.

1. **Infra** (Kafka, Redis, Postgres, JWKS stub): `docker compose up -d`
2. **Detection** (dev mode):
   ```bash
   env $(grep -v '^#' .env | xargs) mvn -f rpe-detection-service/pom.xml spring-boot:run \
     -Dspring-boot.run.profiles=dev \
     -Dspring-boot.run.arguments="--rpe.dev.blockhound.enabled=true --rpe.dev.reactor-debug-agent=true" \
     -Dspring-boot.run.jvmArguments="-XX:+AllowRedefinitionToAddDeleteMethods -Djdk.tracePinnedThreads=full"
   ```
3. **Relay** (new terminal, 8082): `env $(grep -v '^#' .env | xargs) mvn -f rpe-relay-service/pom.xml spring-boot:run`
4. **Alert** (new terminal, 8083): `env $(grep -v '^#' .env | xargs) mvn -f rpe-alert-service/pom.xml spring-boot:run`
5. **Triage** (optional, 8081): `env $(grep -v '^#' .env | xargs) mvn -f rpe-triage-agent/pom.xml spring-boot:run`
6. **Token**: `bash deploy/oauth/generate-jwks.sh && export TOKEN=$(bash deploy/oauth/mint-jwt.sh --ttl 2592000)`
7. **Test**: Postman (import, set variables, send) or the curl checks above.

---

## Token Reference

### Expiry and refresh

A token is valid until `exp`. After that every request returns 401 with a "Jwt expired" message. Mint a new one and
update every place you pasted it (Postman variable, `.env` for Prometheus):

```bash
TOKEN=$(bash deploy/oauth/mint-jwt.sh --ttl 2592000)
```

### Mint options

```bash
bash deploy/oauth/mint-jwt.sh                                   # defaults: 1 hour, scope metrics:scrape
bash deploy/oauth/mint-jwt.sh --ttl 2592000                     # 30 days
bash deploy/oauth/mint-jwt.sh --aud other-service               # negative test: wrong audience
bash deploy/oauth/mint-jwt.sh --scope other:scope               # negative test: missing scope
bash deploy/oauth/mint-jwt.sh --iss "http://my-idp" --aud "x"   # custom; env vars must match
bash deploy/oauth/mint-jwt.sh --sub "test-operator"             # custom subject
bash deploy/oauth/mint-jwt.sh --help
```

Signature: RS256 with `deploy/oauth/keys/private.pem`. Verification: services fetch the public keys from the JWKS
endpoint (`RPE_OAUTH_JWKS_URI`), served from `deploy/oauth/public/jwks.json` by the `jwks-stub` container.

---

## Troubleshooting

| Symptom                                  | Cause                                               | Fix                                                                               |
|------------------------------------------|-----------------------------------------------------|-----------------------------------------------------------------------------------|
| `keys/private.pem missing`               | Keys not generated                                  | `bash deploy/oauth/generate-jwks.sh`                                              |
| `public/jwks.json missing`               | Keys not generated                                  | `bash deploy/oauth/generate-jwks.sh`                                              |
| 401 on a protected endpoint              | No, empty, expired or invalid token                 | Decode with `jwt "$TOKEN"`, check `exp`; mint a new one                           |
| 401 where 403 was expected               | No-scope variable is empty                          | Mint `NO_SCOPE` and paste into `RPE_NO_SCOPE_JWT` Current value                   |
| 401 "Jwt expired"                        | `exp` is in the past                                | Mint a new token                                                                  |
| 401 invalid audience                     | `aud` differs from `RPE_OAUTH_AUDIENCE`             | Mint without `--aud`, or align `.env` (default `rpe-actuator`)                    |
| 401 invalid issuer                       | `iss` differs from `RPE_OAUTH_ISSUER`               | Mint without `--iss`, or align `.env` (default `http://rpe-jwks-stub`)            |
| 401 invalid signature                    | JWKS unreachable, or keys regenerated after minting | Start `jwks-stub`; after regenerating keys, mint a new token and restart services |
| 403 on `/actuator/prometheus`            | Token lacks scope `metrics:scrape`                  | Mint with the default scope                                                       |
| 404 on `/actuator/env`                   | Authenticated, endpoint not exposed                 | Expected                                                                          |
| Connection refused on relay/alert/triage | Wrong port                                          | detection 8080, triage 8081, relay 8082, alert 8083, ingest 9084                  |
| Connection refused on ingest 9084        | Port not published by compose                       | Use `docker compose exec` (see above) or a temporary `ports:` mapping             |
| 503 on `/actuator/health`                | A dependency is down                                | Call with a token to see which component is down                                  |
| Postman sends a blank bearer             | Variable empty or only Initial value set            | Paste into **Current value** and Save; restart Postman if needed                  |

---

## Notes

- **Lab only**: the JWKS stub and test tokens are for dev and lab. Production uses a real identity provider.
- **No business REST API**: the services are Kafka-driven; the only HTTP surface is actuator, plus the ingest webhook.
- **Scope is only enforced on `/actuator/prometheus`**: other protected endpoints accept any valid token.
- **Token reuse**: a minted token works until `exp`; there is no need to mint per request.
