# Official worker image (pre-release)

The official image is a worker that runs a known engine build with known weights, says so in
its heartbeat, and refuses to serve from anything else. It is how two operators who have never
met get the same bytes for the same public-output job. Testnet first.

It is four things. The first two are new in this release; the last two were already in the
worker and are listed so the whole is in one place.

| | What | Where |
|---|---|---|
| Pinned engine and weights | The worker reads the engine's version and each model's digest, compares them with the release pins, and reports them | `OLLAMA_PIN_VERSION`, `OLLAMA_PIN_MODELS`, `OLLAMA_PIN_ENFORCE` |
| Health that survives restarts | The service period and restart count are kept on disk and reported next to `uptimeSeconds` | `HEALTH_STATE_DIR`, `HEALTH_RESTART_GRACE` |
| Deterministic decoding | Public-output jobs run at temperature 0 with a fixed seed and the envelope's context and output limits, thinking off | `internal/pipeline/public.go` |
| RPC failover | `RPC_URL` and `BEACON_API_URL` take several endpoints in order of preference | `docs/install.md` |

## Run it

```
cd deploy/official
cp worker.env.example worker.env      # set WORKER_KEYSTORE_PASSWORD; the rest is testnet
docker compose --env-file pins.env up -d ollama models
docker compose --env-file pins.env run --rm --entrypoint /bin/lightchain-worker worker init
docker compose --env-file pins.env up -d
docker compose logs -f worker
```

`init` is the same command as in `docs/install.md`: it creates or imports the worker key, and
registers and stakes the worker once its address is funded. Run it again after funding.

`docker-compose.yml` starts three services: the engine, pulled by image digest; a one-shot step
that pulls the pinned models and copies each to its network name; and the worker, which starts
only after that step succeeded. `pins.env` is read twice, by compose for the engine image and
by the worker for what it must find. The worker's keystore, its sortition cursor and its health
record live in the `worker-data` volume, so they outlive the container.

On a GPU host, uncomment the `deploy.resources` block of the `ollama` service.

## The pins

| | Pin |
|---|---|
| Engine | Ollama `0.32.15`, image `ollama/ollama@sha256:57d60e686821ea81a7748a3ec8141308c8b8f95b27105713954abf7a6529e700` |
| `llama3-8b` | `llama3:8b`, digest `sha256:365c0bd3c000a25d28ddbf732fe1c6add414de7275464c4e4d1c3b5fcb5d8ad1` |
| `gemma4:e2b` | `gemma4:e2b`, digest `sha256:b37049369adfe3d2b653af0ab301a062ca5cbe96ace6aa0d3f2559ee9b563fc2` |

A model's digest is the sha256 of its registry manifest, and the manifest names every layer,
the weights among them, by its own sha256. So one digest fixes the weights, the prompt template
and the default parameters together. Ollama reports it in `GET /api/tags`, and a model copied
to another name with `ollama cp` keeps it.

At start the worker reads `GET /api/version` and `GET /api/tags` and compares:

- `OLLAMA_PIN_ENFORCE=true` (the official image): a different engine version, different
  weights, a pinned model that is missing, or an engine that cannot be read stops the worker
  with a message naming each difference, for example
  `engine: pinned 0.32.15, running 0.40.24`.
- `OLLAMA_PIN_ENFORCE` unset: the worker starts, logs the difference, and reports it.
- Nothing pinned: nothing is checked. This is an existing install, unchanged.

To pin another model, pull it, read its digest from the engine's `GET /api/tags`, and
add `name=sha256:…` to `OLLAMA_PIN_MODELS` and `registry-name=name` to `OLLAMA_PULL_MODELS`.

The engine version is the one the testnet workers ran on 2027-01-01 (two `gemma4:e2b` workers,
read from their engines). Every pinned model must be present, so a worker pins the models it
serves: `pins.env` ships the `llama3-8b` line and carries the `gemma4:e2b` line as a comment.

## What the heartbeat says

Both heartbeats, through Redis and through the worker gateway, gain three fields:

```json
"runtime": {
  "engine": "ollama",
  "engineVersion": "0.32.15",
  "models": { "llama3-8b": "365c0bd3c000a25d28ddbf732fe1c6add414de7275464c4e4d1c3b5fcb5d8ad1" },
  "pinned": "match"
},
"serviceSince": 1798800000,
"restarts": 2
```

`pinned` is `match`, `mismatch`, `unpinned` (no pins set) or `unknown` (the engine could not be
read). `models` lists the models the worker serves that the engine holds.

`uptimeSeconds` is still the age of the process, so an upgrade resets it. `serviceSince` is
when the current service period began and `restarts` how many times the process restarted
within it. A restart that is back within `HEALTH_RESTART_GRACE` (10 minutes by default)
continues the period; a longer absence begins a new one with `restarts` back at 0, which the
gateway heartbeat leaves out. The record is one small file, `health.json`, under
`HEALTH_STATE_DIR` (`data/health-state` by default), written through a rename so a crash cannot
leave half of it. If the directory cannot be written the worker still runs and says so once;
the period then starts with each process, as before.

A gateway or indexer that does not know these fields ignores them.

## Settings

| Variable | Default | |
|---|---|---|
| `OLLAMA_PIN_VERSION` | unset | Exact engine version the release expects |
| `OLLAMA_PIN_MODELS` | unset | `name=sha256:<digest>`, comma separated; the name as in `SUPPORTED_MODELS` |
| `OLLAMA_PIN_ENFORCE` | `false` | `true`: do not start on a difference. Needs at least one pin |
| `HEALTH_STATE_DIR` | `data/health-state` | Where the service record is kept |
| `HEALTH_RESTART_GRACE` | `10m` | Longest absence that still continues a service period |
