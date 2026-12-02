# ADR 0002: Roteador HTTP: net/http (Go 1.22+)

**Status:** aceito

**Contexto:** o WebServer tem 4 rotas com parâmetro (`/matches/{match_id}/...`).

**Decisão:** usar `http.ServeMux` com padrões de método e rota (`GET /matches/{match_id}`) e `r.PathValue("match_id")`.

**Consequências:** nenhuma dependência extra. Se precisarmos de muitos middlewares ou de grupos de rotas, reavaliamos o chi.
