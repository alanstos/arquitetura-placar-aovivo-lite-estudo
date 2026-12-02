# ADR 0007: Modelo de processamento dos consumers

**Status:** aceito

**Contexto:** os três papéis (`postgres`, `redis-state`, `redis-pubsub`) precisam de entrega at-least-once com idempotência, sem perder a ordem por partida.

**Decisão:**
- **Commit manual** (`DisableAutoCommit`) com `CommitRecords` depois que todos os registros do poll foram gravados. Com `BlockRebalanceOnPoll`, as partições não mudam de dono no meio de um lote; o rebalanceamento só é liberado depois do commit.
- **Processamento sequencial** dos registros do poll. Isso basta para manter a ordem por partição e, portanto, por partida.
- **Grupo novo começa do início do tópico** (`AtStart`): qualquer papel reconstrói seu estado a partir do log.
- **Erro no handler:** 5 tentativas com espera crescente (1 s, 2 s...). Depois disso o processo termina sem commit e o compose o reinicia (`restart: on-failure`). Uma falha nunca é pulada em silêncio.
- **Mensagem inválida** (JSON ou contrato quebrado): é registrada em log e pulada, para não travar a partição (*poison pill*). Não há DLQ.
- **Idempotência por papel:**
  - Postgres: `INSERT ... ON CONFLICT DO NOTHING`. Se nenhuma linha foi inserida, a projeção `matches` não é tocada.
  - Redis state: `Snapshot.Apply` ignora `sequence <= last_sequence`. A leitura, a alteração e a escrita rodam sob `WATCH`/`MULTI`.
  - Redis Pub/Sub: um script Lua guarda a última sequence publicada (`match:{id}:fanout_seq`) e só publica sequences maiores.
- **Shutdown:** no SIGTERM o consumer chama `AllowRebalance` e `Close`, sai do grupo e a outra réplica assume a partição na hora. Sem o `AllowRebalance`, o `Close` trava com `BlockRebalanceOnPoll`, o Docker mata o processo (exit 137) e a partição só é redistribuída quando o *session timeout* expira (45 s). Se o grupo já estiver rebalanceando quando o SIGTERM chega, o `Close` ainda pode esperar até o kill. Continua seguro, só fica mais lento.
- **Snapshot e chaves Redis** ficam em `pkg/livestate`. É um contrato de leitura entre os consumers e o WebServer, sem dependência de Redis.

**Consequências:** derrubar um consumer a qualquer momento gera, no máximo, reprocessamento, e o reprocessamento não tem efeito visível. Uma DLQ e métricas de lag ficam fora do escopo do estudo.
