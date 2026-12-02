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
cmd/main.go                  montagem: config, provider, producer, HTTP, shutdown
internal/provider            interface DataProvider + Update (neutro)
internal/provider/csvprovider  lê CSV, traduz vocabulário, agenda a linha do tempo
internal/ingest              Update → Event: match_id (UUID v5), sequence, payload
internal/kafka               producer franz-go (idempotente, acks=all, key=match_id)
```

- **Trocar de provedor**: criar `internal/provider/<novo>` implementando `DataProvider` e trocar o bloco marcado em `cmd/main.go`. Nada fora de `services/ingestion-api` muda.
- **Sequence em memória**: o replay do CSV é determinístico, então após um restart os mesmos `(match_id, sequence, event_id)` são republicados e os consumers os descartam. Um provedor real exigiria persistir a última sequence por partida (ver ADR 0006).
- **Falha de publish**: a sequence só avança após o ack. Em erro o processo termina (`restart: on-failure`), para nunca haver lacuna.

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
