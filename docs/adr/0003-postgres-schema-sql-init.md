# ADR 0003: Migrações: SQL puro no init do Postgres

**Status:** aceito

**Contexto:** o schema é pequeno e o projeto é de estudo.

**Decisão:** usar arquivos `deploy/postgres/init/NNN_*.sql`, executados pelo entrypoint do Postgres no primeiro start.

**Consequências:** é simples e visível. Esses scripts só rodam com o volume vazio, então mudanças de schema exigem `make reset`. Se o schema passar a evoluir com dados que precisam ser preservados, migramos para golang-migrate.
