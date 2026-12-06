# ADR 0010: Provider manual com tela server-side na IngestionAPI

**Status:** aceito

**Contexto:** o replay do CSV tem horários fixos (offsets a partir do boot) e não permite criar eventos na hora. Para testar localmente, queremos criar jogos e eventos à mão, com o horário atual, sem mudar nada depois do Kafka.

**Decisão:**
- A entrada manual é **mais um `DataProvider`** (`internal/provider/manualprovider`, nome `manual`). Os eventos passam pelo mesmo `Ingestor.Handle` do CSV: `match_id` UUID v5, sequence, validação do contrato e produce idempotente com `key = match_id`.
- A **tela fica na própria IngestionAPI** (`GET /admin`), renderizada no servidor com `html/template` e formulários puros (POST-Redirect-GET, sem JavaScript).
- **Rejeitado: `/admin` no frontend com o WebServer publicando no Kafka.** O WebServer passaria a falar com o Kafka, e a sequence de uma partida teria dois donos. Isso viola as regras 4 e 8 do CLAUDE.md.
- **Um `Ingestor` por provider.** O nome do provider entra no hash do `match_id`, então jogos `csv` e `manual` nunca colidem.
- **Comandos serializados no `Stream`.** O handler HTTP entrega um comando a um canal. A goroutine do `Stream` valida o ciclo de vida (agendado → início → intervalo → 2º tempo → fim; gols e cartões só com bola rolando), publica e só então atualiza o estado. Quem chamou recebe a resposta depois do ack do Kafka.
- **Relógio real.** `MATCH_STARTED` e `SECOND_HALF_STARTED` saem com `clock_rate = 1` e `occurred_at = agora`. O minuto de gols e cartões é calculado pelo tempo decorrido no período, e o formulário permite informar outro.
- **`PROVIDER=csv|manual|both`** (padrão `both`) escolhe os providers ativos. O `/admin` só existe com o manual ativo.

**Limite aceito:** o estado do provider manual e as sequences ficam em memória (ver ADR 0006). Um restart da IngestionAPI esquece os jogos manuais. Eles continuam no Postgres e no Redis com o último status (por exemplo, "ao vivo"), mas não podem mais receber eventos pela tela. Como o ID externo usa o timestamp de criação, jogos novos nunca reaproveitam um `match_id` antigo. Para limpar tudo: `make reset`.

**Consequências:** nenhuma mudança em consumers, WebServer ou frontend. A tela é simples e feia de propósito. Se a entrada manual virar algo além de teste local, o estado precisará ser persistido (opções no ADR 0006).
