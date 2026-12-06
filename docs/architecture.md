# Arquitetura

## Componentes

| Componente | Responsabilidade | Conhece o provedor? |
|---|---|---|
| IngestionAPI | Lê o provedor (`DataProvider`), traduz para o evento canônico, gera `match_id`/`sequence`, publica no Kafka | **Sim (único)** |
| Kafka `match-events` | Log ordenado por partida (2 partições, key = `match_id`) | Não |
| consumers `postgres` | Histórico imutável + projeção `matches` | Não |
| consumers `redis-state` | Snapshot ao vivo por partida | Não |
| consumers `redis-pubsub` | Fan-out em tempo real para o WebServer | Não |
| WebServer | REST + SSE para o frontend | Não |

## Por que a ordem é garantida

O Kafka só garante ordem **dentro de uma partição**. Como a chave da mensagem é o `match_id`, todos os eventos de uma partida caem na mesma partição. Dentro de um consumer group, cada partição é lida por um único consumer por vez. Resultado: cada partida é processada em ordem de `sequence`, mesmo com 2 réplicas no grupo `persistence`.

## Por que reprocessar é seguro

Os consumers fazem commit do offset **depois** de gravar. Se um consumer cair entre a gravação e o commit, o evento é relido (at-least-once). A duplicata é neutralizada pela idempotência:

- Postgres: `UNIQUE (match_id, sequence)` + `INSERT ... ON CONFLICT DO NOTHING`.
- Redis: o snapshot guarda `last_sequence`; eventos com `sequence <= last_sequence` são ignorados.

## Contrato do evento canônico (v1)

Definido em [`pkg/events/event.go`](../pkg/events/event.go).

```json
{
  "schema_version": 1,
  "event_id": "b0c1…-5…",
  "match_id": "9a3e…-5…",
  "sequence": 4,
  "type": "GOAL",
  "minute": 23,
  "occurred_at": "2026-12-01T20:23:00Z",
  "team": "home",
  "player": "Rafael Lima",
  "payload": {}
}
```

| Campo | Regra |
|---|---|
| `schema_version` | Versão do contrato. Hoje `1`. |
| `event_id` | UUID v5 de `(match_id, sequence)`: reingerir gera o mesmo ID. |
| `match_id` | UUID v5 de `(provider, external_id)`. Opaco e determinístico. |
| `sequence` | Começa em 1 e cresce 1 a 1 por partida. |
| `type` | `MATCH_SCHEDULED`, `MATCH_STARTED`, `GOAL`, `YELLOW_CARD`, `RED_CARD`, `HALF_TIME`, `SECOND_HALF_STARTED`, `MATCH_FINISHED` |
| `minute` | Minuto da partida (0 antes do início). |
| `occurred_at` | Instante real (UTC). O cronômetro do cliente é calculado a partir dos `occurred_at` de `MATCH_STARTED` e `SECOND_HALF_STARTED`. |
| `team` | `home` ou `away`; obrigatório para gol e cartões. |
| `player` | Opcional. |
| `payload` | JSON livre. Em `MATCH_SCHEDULED`: `{home_team, away_team, kickoff_at}`. Em `MATCH_STARTED` e `SECOND_HALF_STARTED`: `{clock_rate}`. |

`MATCH_SCHEDULED` é sempre o `sequence = 1` de uma partida e carrega os dados de cadastro, para que consumers e WebServer não precisem consultar o provedor.

### Cronômetro e `clock_rate`

O cliente calcula o relógio sem receber "ticks" do servidor:

```
minuto = minuto_base_do_período + (agora - occurred_at_do_início_do_período) × clock_rate
```

`clock_rate` é 1 com um provedor real e igual a `REPLAY_SPEED` no replay do CSV (60 → 1 minuto de jogo por segundo). Ausente ou 0 significa 1.

## IngestionAPI por dentro

```
cmd/main.go                  montagem: config, providers (PROVIDER), producer, HTTP, shutdown
internal/provider            interface DataProvider + Update (neutro)
internal/provider/csvprovider  lê CSV, traduz vocabulário, agenda a linha do tempo
internal/provider/manualprovider  jogos e eventos digitados na tela, com o horário atual
internal/admin               tela server-side GET /admin (html/template, só formulários)
internal/ingest              Update → Event: match_id (UUID v5), sequence, payload
internal/kafka               producer franz-go (idempotente, acks=all, key=match_id)
```

- **Trocar de provedor**: criar `internal/provider/<novo>` implementando `DataProvider` e adicionar um bloco no trecho marcado em `cmd/main.go`. Nada fora de `services/ingestion-api` muda.
- **Vários providers**: `PROVIDER=csv|manual|both` (padrão `both`). Cada provider roda em sua goroutine com o próprio `Ingestor`. Como o nome do provider entra no `match_id`, os IDs não colidem.
- **Provider manual** (ADR 0010): a tela `/admin` entrega comandos ao `Stream` do provider, que valida o ciclo de vida, publica e só responde depois do ack. Os inícios de período saem com `clock_rate = 1`.
- **Sequence em memória**: o replay do CSV é determinístico, então após um restart os mesmos `(match_id, sequence, event_id)` são republicados e os consumers os descartam. Um provedor real exigiria persistir a última sequence por partida (ver ADR 0006).
- **Falha de publish**: a sequence só avança após o ack. Em erro o processo termina (`restart: on-failure`), para nunca haver lacuna.

## Consumers por dentro

Um binário (`services/consumers`), papel escolhido por `--role`. Cada papel tem o próprio consumer group e por isso recebe **todos** os eventos.

```
cmd/main.go            montagem: role → grupo, conexões, shutdown
internal/kafka         loop comum: poll → handler → commit (manual, depois de gravar)
internal/postgres      role postgres: match_events + projeção matches na mesma transação
internal/redisstate    role redis-state: snapshot por partida (WATCH/MULTI)
internal/fanout        role redis-pubsub: script Lua que publica uma vez por sequence
```

| Role | Grupo | Réplicas | Grava | Idempotência |
|---|---|---|---|---|
| `postgres` | `persistence` | 2 | `match_events`, `matches` | `ON CONFLICT DO NOTHING`; projeção só muda se o insert gravou |
| `redis-state` | `live-state` | 1 | `match:{id}:snapshot`, `matches:live` | `sequence <= last_sequence` ignorado |
| `redis-pubsub` | `live-fanout` | 1 | canais `match:{id}` e `matches` | `match:{id}:fanout_seq` no script Lua |

Detalhes e motivos no [ADR 0007](adr/0007-consumer-processing-model.md).

### Redis (`pkg/livestate`)

| Chave / canal | Tipo | Conteúdo |
|---|---|---|
| `match:{id}:snapshot` | string (JSON) | `Snapshot`: times, status, placar, `minute`, `clock`, `cards`, `last_sequence`, `recent_events` (últimos 20) |
| `matches:live` | set | IDs das partidas em andamento (`live` ou `half_time`) |
| `match:{id}:fanout_seq` | string | última sequence publicada no Pub/Sub |
| `match:{id}` | canal Pub/Sub | evento canônico (JSON) de uma partida |
| `matches` | canal Pub/Sub | eventos de todas as partidas (atualizar a listagem) |

O `clock` do snapshot traz `running`, `period`, `base_minute` (0 ou 45), `period_started_at` e `clock_rate`. O cliente calcula `minuto = base_minute + (agora - period_started_at) × clock_rate`. Com o relógio parado (intervalo, fim), ele mostra `minute`.

O status da partida (`scheduled`, `live`, `half_time`, `finished`) é derivado do tipo de evento por `events.StatusAfter`, igual no Postgres e no Redis.

## Dados mockados (`data/`)

Dois arquivos, imitando APIs reais (fixtures + eventos):

- `matches.csv`: `external_id, home_team, away_team, kickoff_offset`. O `kickoff_offset` é relativo ao instante em que a IngestionAPI sobe:
  - `0s` → partida **ao vivo**, reproduzida segundo a linha do tempo;
  - negativo (`-72h`) → partida **passada**, publicada de uma vez para popular histórico/estatísticas;
  - positivo (`3h`) → partida **agendada**, só o `MATCH_SCHEDULED` é publicado.
- `events.csv`: `external_match_id, elapsed_seconds, kind, minute, side, player`. `elapsed_seconds` é o tempo real desde o pontapé inicial (inclui o intervalo); com velocidade 60x, uma partida de 110 min dura ~110 s. `kind` usa o vocabulário do provedor (`kickoff`, `goal`, `yellow`, `red`, `halftime`, `second_half`, `fulltime`), traduzido pela IngestionAPI.

## Schema do Postgres

Ver [`deploy/postgres/init/001_schema.sql`](../deploy/postgres/init/001_schema.sql):

- `match_events`: log de eventos (fonte de verdade do histórico).
- `matches`: projeção por partida (placar, status, `last_sequence`), atualizada na mesma transação do insert.

## WebServer por dentro

```
cmd/main.go          montagem: config, Postgres, Redis, HTTP, shutdown
internal/api         rotas, handlers REST, SSE, estatísticas
internal/postgres    lista de partidas e log de eventos
internal/redislive   snapshot e Subscribe no Pub/Sub
```

| Rota | Fonte |
|---|---|
| `GET /matches` | Postgres `matches` |
| `GET /matches/{id}` | Redis enquanto `status != finished`; depois Postgres (eventos → `Snapshot.Apply`) |
| `GET /matches/{id}/events` | Redis Pub/Sub `match:{id}` + snapshot |
| `GET /matches/{id}/stats` | Postgres `match_events` |
| `GET /events` | Redis Pub/Sub `matches` |

O detalhe usa o **mesmo `Snapshot.Apply`** do consumer `redis-state`. Por isso uma partida lida do Redis e uma reconstruída do Postgres têm exatamente o mesmo formato.

### Protocolo SSE da partida

```mermaid
sequenceDiagram
    participant B as Browser
    participant W as WebServer
    participant R as Redis
    B->>W: GET /matches/{id}/events (Last-Event-ID?)
    W->>R: SUBSCRIBE match:{id} (espera confirmação)
    W->>R: GET match:{id}:snapshot
    alt sem Last-Event-ID, ou lacuna maior que recent_events
        W-->>B: event: snapshot, id: last_sequence
    else reconexão coberta pelo snapshot
        W-->>B: event: match_event (só os que faltaram)
    end
    loop Pub/Sub
        R-->>W: evento
        W-->>B: event: match_event, id: sequence (só se sequence > último enviado)
    end
```

Detalhes e motivos no [ADR 0008](adr/0008-sse-protocol.md).

## Frontend por dentro

```
web/src/lib/types.ts        tipos espelhando o JSON do WebServer
web/src/lib/api.ts          chamadas REST (sempre /api/...)
web/src/lib/matchState.ts   applyEvent: mesmas regras do Snapshot.Apply + detecção de lacuna
web/src/lib/clock.ts        cronômetro calculado no cliente
web/src/lib/hooks.ts        useMatchStream (SSE da partida), useMatches (lista + /events)
web/src/components/         MatchList, MatchPage, LiveMatch, FinishedMatch, Scoreboard...
web/nginx.conf              serve o build e faz proxy de /api (buffering desligado para SSE)
```

Telas, escolhidas pelo hash da URL:
- `#/`: listagem (ao vivo, próximas, encerradas). Recarrega `GET /matches` quando chega qualquer evento em `GET /events`.
- `#/matches/{id}`: se a partida está encerrada, mostra as estatísticas (`/stats`, sem tempo real). Senão, acompanha a partida por SSE. Quando ela termina, aparece o botão "Ver estatísticas".

Regras do cliente ao receber eventos ([ADR 0009](adr/0009-frontend.md)):

| Chega | Ação |
|---|---|
| `snapshot` | Substitui o estado |
| `match_event` com `sequence = last + 1` | Aplica (`applyEvent`) e dispara animação se for gol ou cartão |
| `match_event` com `sequence <= last` | Ignora (duplicata) |
| `match_event` com `sequence > last + 1` | Lacuna: recarrega `GET /matches/{id}` |
| conexão caiu | O `EventSource` reconecta com `Last-Event-ID`. Se o browser desistir (resposta não-200), o hook cria outro em 3 s com `?last_event_id=` |

O cronômetro depende do relógio do browser estar próximo do relógio do servidor (`occurred_at` é UTC do servidor). No compose local é a mesma máquina.
