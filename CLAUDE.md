# CLAUDE.md

Guia para o Claude (e humanos) ao evoluir este projeto. **Projeto de estudo**: priorize clareza e código simples; nada de otimização prematura.

## Idioma

- Conversa, comentários explicativos em docs e respostas: **português**.
- Código, identificadores, comentários no código, mensagens de commit: **inglês**.

## Arquitetura (resumo)

```
DataProvider (CSV | manual /admin) → IngestionAPI → Kafka (match-events, 2 partições, key=match_id)
   → consumers --role=postgres      (grupo persistence, 2 réplicas) → Postgres
   → consumers --role=redis-state   (grupo live-state,  1 réplica)  → Redis snapshot
   → consumers --role=redis-pubsub  (grupo live-fanout, 1 réplica)  → Redis Pub/Sub
→ WebServer (REST + SSE) → Frontend React
```

Detalhes em [docs/architecture.md](docs/architecture.md); decisões em [docs/adr/](docs/adr/).

## Estrutura

| Caminho | O quê |
|---|---|
| `pkg/events` | Contrato canônico (`Event`, tipos, `MatchStatus`, `MatchID`/`EventID` UUID v5, validação). Sem dependências externas. |
| `pkg/config` | Leitura de env vars com default. |
| `pkg/livestate` | Snapshot do Redis (`Snapshot.Apply`), nomes de chaves e canais. Contrato entre consumers e WebServer. Sem dependência de Redis. |
| `services/ingestion-api` | Único serviço que conhece o provedor. Interface `DataProvider`, `csvprovider`, `manualprovider` + tela server-side `/admin` (`internal/admin`), producer Kafka. `PROVIDER=csv\|manual\|both`. |
| `services/consumers` | Um binário, papel escolhido por `--role`. Loop Kafka comum em `internal/kafka`; um handler por papel. |
| `services/web-server` | Única API do frontend (REST + SSE). Lê Postgres e Redis; nunca Kafka. Handlers em `internal/api` dependem de interfaces (`History`, `Live`). |
| `web/` | React + Vite + TypeScript, sem router nem libs de estado. Chama sempre `/api/*` (proxy do Vite em dev, nginx no compose). Lógica pura em `src/lib` (com testes vitest). |
| `data/` | CSV mockado (`matches.csv`, `events.csv`). |
| `deploy/` | `docker-compose.yml`, `go.Dockerfile` (imagem única para os serviços Go, `--build-arg SERVICE=<nome>`) e SQL de init do Postgres. |

Go workspace (`go.work`) com um módulo por pasta acima. Módulos importam `pkg/*` pelo caminho `github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/...`.

## Comandos

| Comando | Faz |
|---|---|
| `make up` / `make down` | Sobe/derruba a stack (mantém volumes). |
| `make reset` | Derruba e **apaga volumes** (necessário para reexecutar o SQL de init). |
| `make ps`, `make logs s=<svc>` | Status e logs. |
| `make topics`, `make tail`, `make groups` | Inspeção do Kafka. |
| `make subscribe [ch=match:<id>]` | Acompanha o Redis Pub/Sub (padrão: canal `matches`). |
| `make psql`, `make redis-cli` | Shells nos bancos. |
| `make up REPLAY_SPEED=10` | Sobe com outra velocidade de replay (ou defina no `.env`). |
| `make status` | Status da IngestionAPI (providers, última sequence por partida). |
| `make admin`, `make up PROVIDER=manual` | Tela de eventos manuais em `:8081/admin`; `PROVIDER` = `csv`, `manual` ou `both` (padrão). |
| `make web-install`, `make web-dev`, `make web-test`, `make web-build` | Frontend (Node 22+ local). Dev server em `:5173`; no compose, `:3000`. |
| `make matches`, `make watch id=<match_id>` | WebServer: lista de partidas e SSE de uma partida. |
| `make test`, `make vet`, `make fmt`, `make tidy` | Go. Sem Go local, rodam em container `golang:1.26-alpine`. |

## Regras invioláveis

1. **Ordem por partida**: toda mensagem Kafka usa `key = match_id`. Nunca publique sem chave nem mude o número de partições sem ADR.
2. **IDs**: `match_id` e `event_id` são UUID v5 determinísticos (`pkg/events`). Nunca exponha IDs do provedor nem IDs sequenciais fora da IngestionAPI. Os namespaces UUID em `ids.go` nunca mudam.
3. **Contrato**: mudanças em `pkg/events.Event` que quebram compatibilidade exigem incrementar `SchemaVersion` e manter leitura da versão anterior. Campos novos opcionais não quebram.
4. **Isolamento do provedor**: trocar CSV por API real só pode alterar `services/ingestion-api`. Vocabulário do provedor (`kickoff`, `yellow`...) é traduzido lá.
5. **Idempotência**: todo consumer tolera reprocessamento. Postgres via `UNIQUE(match_id, sequence)` + `ON CONFLICT DO NOTHING`; Redis ignorando `sequence <= last_applied`.
6. **Commit de offset só depois de gravar** (at-least-once + idempotência = efeito exactly-once).
7. **Producer idempotente** com `acks=all`.
8. **Sequence nunca pula**: a IngestionAPI só avança a sequence depois do ack do Kafka; em erro de publish o processo termina e o replay recomeça (determinístico).
9. Configuração apenas por env vars (via `pkg/config`), com defaults que funcionam no compose.

## Convenções

- Commits pequenos, Conventional Commits em inglês (`feat(scope): ...`, `fix`, `chore`, `docs`, `test`).
- Go: `gofmt`, erros com contexto (`fmt.Errorf("...: %w", err)`), `log/slog` para logs, `context.Context` para cancelamento/shutdown.
- HTTP com `net/http` (padrões de rota do Go 1.22+). Kafka com `franz-go`.
- Schema do Postgres em `deploy/postgres/init/*.sql` (SQL puro, numerado).
- Testes de unidade ao lado do código (`*_test.go`).
- Módulos de serviço referenciam `pkg/*` com `require ... v0.0.0` + `replace => ../../pkg/...` no `go.mod` (assim `go mod tidy` funciona por módulo).
- Código de serviço fica em `internal/`; `cmd/main.go` só faz a montagem (config, dependências, shutdown).

## Fases

1. ✅ Monorepo, compose, contrato do evento.
2. ✅ IngestionAPI + CsvProvider → Kafka.
3. ✅ Consumers (postgres, redis-state, redis-pubsub).
4. ✅ WebServer REST + SSE.
5. ✅ Frontend.
6. ✅ Docs finais e testes de ordem/idempotência.

Pare ao fim de cada fase e mostre como validar.

## Fora de escopo

Autenticação, deploy em nuvem, múltiplos esportes, API real de provedor, Redis Streams, Kubernetes.
