# ADR 0005: Tipo de evento MATCH_SCHEDULED

**Status:** aceito

**Contexto:** `GET /matches` precisa listar partidas agendadas e mostrar o nome dos times. Os tipos originais começam em `MATCH_STARTED`.

**Decisão:** acrescentar `MATCH_SCHEDULED` (sempre `sequence = 1`) com payload `{home_team, away_team, kickoff_at}`.

**Consequências:** todo o cadastro da partida trafega pelo próprio Kafka. Nenhum serviço além da IngestionAPI consulta o provedor.
