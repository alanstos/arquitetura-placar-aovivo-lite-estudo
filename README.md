# Placar ao vivo (lite): estudo de arquitetura orientada a eventos

Projeto **didático** de um placar de futebol em tempo real usando Kafka, Redis, Postgres e SSE, com backend em Go e frontend em React.

- Placar atualiza sem recarregar a página (Server-Sent Events).
- Animações de gol e cartões, cronômetro da partida.
- Estatísticas de partidas encerradas.
- Dados vindos de um CSV mockado, reproduzido em velocidade configurável (1x, 10x, 60x).

## Fluxo

```mermaid
flowchart LR
    CSV[(data/*.csv)] --> ING[IngestionAPI<br/>DataProvider → evento canônico]
    ING -- "key = match_id" --> K[[Kafka<br/>match-events · 2 partições]]
    K --> PG_C[consumers --role=postgres<br/>grupo persistence ×2]
    K --> RS_C[consumers --role=redis-state<br/>grupo live-state]
    K --> PS_C[consumers --role=redis-pubsub<br/>grupo live-fanout]
    PG_C --> PG[(Postgres)]
    RS_C --> RD[(Redis snapshot)]
    PS_C --> PUB((Redis Pub/Sub))
    PG --> WEB[WebServer<br/>REST + SSE]
    RD --> WEB
    PUB --> WEB
    WEB --> FE[Frontend React]
```

## Pré-requisitos (WSL2)

- Docker + Docker Compose v2
- `make` (`sudo apt install make`)
- Go 1.26+ é **opcional**: sem ele, `make test` roda Go dentro de um container.
- Node 22+ (a partir da fase 5)

## Como rodar

```bash
make up        # sobe Kafka (KRaft), Postgres, Redis, IngestionAPI e consumers
make ps        # tudo "healthy"; kafka-init "Exited (0)"
make topics    # match-events com 2 partições
make status    # replay: última sequence publicada por partida
make tail      # mensagens do tópico (chave = match_id, com partição)
make groups    # consumer groups: dono de cada partição e lag
make subscribe # eventos chegando no Redis Pub/Sub (ch=match:<id> para uma partida)
make psql      # SELECT * FROM matches;
make redis-cli # GET match:<id>:snapshot
make test      # testes Go
make down      # para tudo (make reset apaga também os dados)
```

`make help` lista todos os alvos.

### Replay dos dados

A IngestionAPI reproduz `data/*.csv` em `REPLAY_SPEED` (padrão **60x**: 1 minuto de jogo por segundo, partida inteira em ~110 s). Para mudar: `make up REPLAY_SPEED=10` ou crie um `.env` a partir do `.env.example`.

Para **assistir de novo** do zero: `make reset && make up`. Só reiniciar a IngestionAPI republica os mesmos eventos (mesmos IDs e sequences), que os consumers descartam como duplicatas.

## Endpoints

**IngestionAPI** (`localhost:8081`, operacional): `GET /healthz`, `GET /status`.

### WebServer (fase 4)

| Método | Rota | Descrição |
|---|---|---|
| GET | `/matches` | Lista partidas (ao vivo, agendadas, finalizadas) |
| GET | `/matches/{match_id}` | Detalhe (ao vivo: Redis; finalizada: Postgres) |
| GET | `/matches/{match_id}/events` | SSE: snapshot + eventos, `id: <sequence>`, suporta `Last-Event-ID` |
| GET | `/matches/{match_id}/stats` | Estatísticas de partida encerrada |

`match_id` é sempre UUID v5, nunca sequencial.

## Estrutura

```
pkg/events  pkg/config                 # contrato compartilhado e config
pkg/livestate                          # snapshot e chaves do Redis (consumers ↔ WebServer)
services/{ingestion-api,consumers,web-server}
web/                                   # React (fase 5)
data/                                  # CSV mockado
deploy/                                # docker-compose + SQL
docs/                                  # arquitetura e ADRs
```

Veja também [docs/architecture.md](docs/architecture.md) e [CLAUDE.md](CLAUDE.md).

## Status

- [x] Fase 1: monorepo, infraestrutura e contrato do evento
- [x] Fase 2: IngestionAPI
- [x] Fase 3: Consumers
- [ ] Fase 4: WebServer
- [ ] Fase 5: Frontend
- [ ] Fase 6: Documentação final e testes de ordem/idempotência
