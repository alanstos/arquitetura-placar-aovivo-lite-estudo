# ADR 0004: Réplicas dos consumers

**Status:** aceito

**Decisão:**
- `persistence` (role `postgres`): 2 réplicas. Com 2 partições, cada réplica fica com uma partição, e derrubar uma mostra o rebalanceamento.
- `live-state` (role `redis-state`): 1 réplica.
- `live-fanout` (role `redis-pubsub`): 1 réplica.

**Consequências:** o grupo A demonstra escalabilidade e failover. Os grupos B podem ser escalados depois com `docker compose up --scale`, sem mudar código, porque a idempotência já cobre o reprocessamento após um rebalance. Réplicas além do número de partições ficam ociosas.
