# ADR 0008: Protocolo SSE do WebServer

**Status:** aceito

**Contexto:** o browser precisa do estado atual da partida e depois de cada evento, em ordem, sem lacunas, mesmo com reconexões. Redis Pub/Sub não guarda mensagens: o que foi publicado sem ninguém escutando se perde.

**Decisão:**
- **Inscrever antes de ler o snapshot.** O `Subscribe` só retorna depois da confirmação do Redis. Na ordem inversa, um evento publicado entre ler o snapshot e se inscrever se perderia. Assim, no pior caso, ele chega duas vezes (no snapshot e no Pub/Sub) e a cópia é descartada.
- **`id` do SSE = `sequence`** (no snapshot, `last_sequence`). O servidor só envia eventos com `sequence` maior que o último enviado.
- **Reconexão:** com `Last-Event-ID` (ou `?last_event_id=`), se os `recent_events` do snapshot cobrem a lacuna, o servidor envia só os eventos que faltaram. Senão (lacuna grande ou id maior que o snapshot, como depois de um reset), envia um snapshot novo.
- **Lacuna ao vivo** (`sequence > último + 1`, mensagem perdida no Pub/Sub): o servidor envia um snapshot novo. Como `redis-state` e `redis-pubsub` são grupos independentes, o snapshot pode estar atrás do Pub/Sub. Nesse caso o evento segue assim mesmo e o cliente (fase 5) detecta a lacuna e recarrega o detalhe.
- **Heartbeat** (`: ping`) a cada `SSE_HEARTBEAT` (15 s) e `retry: 3000`.
- **Uma conexão Redis por cliente SSE** (cada `Subscribe` usa a sua). É simples e suficiente para o estudo. Em escala, um único subscriber por canal distribuiria os eventos em memória.
- **Shutdown:** o contexto das requisições deriva do contexto do sinal (`BaseContext`), então um SIGTERM encerra todos os streams abertos e o `Shutdown` não fica esperando.
- **Partida finalizada:** o detalhe vem do Postgres, reconstruído com `Snapshot.Apply`. O Postgres é o histórico durável, e o snapshot no Redis é só para o tempo real.

**Consequências:** o cliente pode ser simples: aplicar `snapshot`, aplicar `match_event` com `sequence = último + 1` e, se vier uma lacuna, recarregar `GET /matches/{id}`.
