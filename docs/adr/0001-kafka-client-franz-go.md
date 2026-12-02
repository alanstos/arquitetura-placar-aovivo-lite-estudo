# ADR 0001: Cliente Kafka em Go: franz-go

**Status:** aceito

**Contexto:** precisamos de um producer idempotente (`acks=all`) e de consumers com commit manual do offset depois de gravar.

**Decisão:** usar [`github.com/twmb/franz-go`](https://github.com/twmb/franz-go).

**Consequências:** o producer é idempotente por padrão e tem suporte completo a consumer groups e commits manuais (`DisableAutoCommit` + `CommitRecords`). É mantido ativamente e não usa CGO. A API é um pouco maior que a do `segmentio/kafka-go`.
