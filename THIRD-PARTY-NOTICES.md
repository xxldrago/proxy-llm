# Third-party notices

This project combines code and design from these repositories:

- **jasonxu114514/opencode2api** (GPL-3.0): base gateway, protocol conversion, model catalog, rotation, WARP pool, WebUI, configuration and telemetry (`internal/*`, `webui/*`, `cmd/opencode2api`).
- **ihsan-ramadhan/bansos-router** (GPL-3.0): keyless upstream definitions and failover behavior ported to Go in `internal/keyless` (KiloCode gateway, LLM7, OVHcloud AI Endpoints catalogs, free-model filters, prefix routing and model parking/cooldown logic).
- **Quorinex/Freebuff2API** (MIT): Freebuff upstream behavior ported to Go in `internal/freebuff` (token pool, managed agent runs, free session, model registry, request metadata shaping).

The combined work is distributed under GPL-3.0-or-later, consistent with the base project and bansos-router. The MIT-licensed Freebuff2API portions are included under the terms of the MIT License.
