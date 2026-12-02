# ADR 0006: Sequence da IngestionAPI em memória

**Status:** aceito (revisar ao integrar um provedor real)

**Contexto:** cada partida precisa de uma `sequence` crescente, sem lacunas e sem repetição de valor para eventos diferentes.

**Decisão:** a IngestionAPI mantém a última sequence por partida em memória. Ela só avança depois que o Kafka confirma a escrita (ack).

**Por que funciona agora:** o replay do CSV é determinístico. Depois de um restart, o mesmo evento recebe a mesma `sequence` e o mesmo `event_id`. O Kafka fica com cópias, e os consumers descartam as duplicatas por `(match_id, sequence)`.

**Limite:** com um provedor real, um restart no meio da partida zeraria o contador, e eventos novos receberiam sequences já usadas. Opções para esse caso:
1. persistir a última sequence por partida (Redis ou Postgres);
2. derivar a sequence de um ID ordenado do próprio provedor;
3. guardar o mapeamento `provider_event_id → sequence`.

Isso fica fora do escopo enquanto só existir o CsvProvider.
