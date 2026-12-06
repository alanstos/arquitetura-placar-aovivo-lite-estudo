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
make up        # sobe tudo: Kafka (KRaft), Postgres, Redis, IngestionAPI, consumers, WebServer e frontend
```

Abra **http://localhost:3000** e clique na partida **Ao vivo**. Com a velocidade padrão (60x), a partida inteira dura ~2 minutos: placar, cronômetro, animações de gol e cartão e linha do tempo atualizam sem recarregar a página. Para assistir de novo: `make reset && make up`.

Inspeção e testes:

```bash
make ps        # tudo "healthy"; kafka-init "Exited (0)"
make topics    # match-events com 2 partições
make status    # replay: última sequence publicada por partida
make tail      # mensagens do tópico (chave = match_id, com partição)
make groups    # consumer groups: dono de cada partição e lag
make subscribe # eventos chegando no Redis Pub/Sub (ch=match:<id> para uma partida)
make psql      # SELECT * FROM matches;
make redis-cli # GET match:<id>:snapshot
make matches   # GET /matches no WebServer
make watch id=<match_id>  # SSE da partida no terminal
make test      # testes Go
make web-test  # testes e type check do frontend (precisa de Node 22+)
make down      # para tudo (make reset apaga também os dados)
```

`make help` lista todos os alvos.

### Frontend em modo dev

Com a stack no ar, `make web-install` (uma vez) e `make web-dev`: o Vite sobe em http://localhost:5173 com hot reload e faz proxy de `/api` para o WebServer (`localhost:8080`).

### Replay dos dados

A IngestionAPI reproduz `data/*.csv` em `REPLAY_SPEED` (padrão **60x**: 1 minuto de jogo por segundo, partida inteira em ~110 s). Para mudar: `make up REPLAY_SPEED=10` ou crie um `.env` a partir do `.env.example`.

Para **assistir de novo** do zero: `make reset && make up`. Só reiniciar a IngestionAPI republica os mesmos eventos (mesmos IDs e sequences), que os consumers descartam como duplicatas.

### Eventos manuais (tela admin)

Para testar com horários reais, crie jogos e eventos à mão em **http://localhost:8081/admin** (`make admin` mostra a URL):

1. **Novo jogo**: mandante, visitante e início em N minutos (padrão: agora).
2. Botões do ciclo de vida: **Início do jogo → Intervalo → Início do 2º tempo → Fim de jogo**.
3. Com o jogo ao vivo: **gol, cartão amarelo ou vermelho**, com time, jogador opcional e minuto (vazio = calculado pelo tempo decorrido).

Cada ação publica um evento no Kafka (provider `manual`) e segue o fluxo normal até o frontend em http://localhost:3000. O relógio anda em tempo real (`clock_rate = 1`).

A variável `PROVIDER` escolhe as fontes: `both` (padrão, CSV + tela), `csv` ou `manual`. Exemplo: `make up PROVIDER=manual`. Os jogos manuais ficam em memória: depois de um restart da IngestionAPI, crie jogos novos (veja o [ADR 0010](docs/adr/0010-manual-provider.md)).

## Endpoints

**IngestionAPI** (`localhost:8081`, operacional): `GET /healthz`, `GET /status` e `GET /admin` (tela de eventos manuais, com `PROVIDER=manual|both`).

### WebServer (`localhost:8080`)

| Método | Rota | Descrição |
|---|---|---|
| GET | `/matches[?status=]` | Lista partidas (Postgres). `status`: `scheduled`, `live`, `half_time`, `finished` |
| GET | `/matches/{match_id}` | Detalhe: snapshot do Redis enquanto não terminou; reconstruído do Postgres depois. Campo `source` diz de onde veio |
| GET | `/matches/{match_id}/events` | SSE da partida (abaixo) |
| GET | `/matches/{match_id}/stats` | Estatísticas (gols por tempo, artilheiros, cartões, linha do tempo), do Postgres |
| GET | `/events` | SSE com eventos de todas as partidas (para a listagem) |
| GET | `/healthz` | Health check |

**SSE da partida**: ao conectar, chega um `event: snapshot` (com `id` = `last_sequence`) e depois um `event: match_event` por evento (com `id` = `sequence`). Ao reconectar com `Last-Event-ID` (o `EventSource` envia sozinho) ou `?last_event_id=`, o servidor manda só o que faltou; se não conseguir, manda um snapshot novo.

```
retry: 3000

event: snapshot
id: 7
data: {"match_id":"…","status":"live","home_score":1,…,"source":"redis"}

event: match_event
id: 8
data: {"schema_version":1,"sequence":8,"type":"SECOND_HALF_STARTED",…}
```

`match_id` é sempre UUID v5, nunca sequencial.

## Estrutura

```
pkg/events  pkg/config                 # contrato compartilhado e config
pkg/livestate                          # snapshot e chaves do Redis (consumers ↔ WebServer)
services/{ingestion-api,consumers,web-server}
web/                                   # React + Vite + TypeScript (nginx no compose)
data/                                  # CSV mockado
deploy/                                # docker-compose + SQL
docs/                                  # arquitetura e ADRs
```

Veja também [docs/architecture.md](docs/architecture.md) e [CLAUDE.md](CLAUDE.md).

## Status

- [x] Fase 1: monorepo, infraestrutura e contrato do evento
- [x] Fase 2: IngestionAPI
- [x] Fase 3: Consumers
- [x] Fase 4: WebServer
- [x] Fase 5: Frontend
- [x] Fase 6: Documentação final e testes de ordem/idempotência
