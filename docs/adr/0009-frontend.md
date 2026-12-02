# ADR 0009: Frontend simples, sem router nem biblioteca de estado

**Status:** aceito

**Contexto:** o frontend tem duas telas (lista e partida), um stream SSE por tela e regras de aplicação de eventos que precisam ser fáceis de ler e de testar.

**Decisão:**
- **Roteamento por hash** (`#/`, `#/matches/{id}`) com um hook de 10 linhas, sem `react-router`.
- **Estado em hooks** (`useMatchStream`, `useMatches`), sem Redux/Zustand/React Query.
- **Lógica pura separada** em `src/lib` (`applyEvent`, `clockLabel`), testada com Vitest. `applyEvent` repete as regras do `Snapshot.Apply` do Go e acrescenta a detecção de lacuna.
- **Mesma origem**: o browser chama sempre `/api/*`. Em dev o proxy do Vite encaminha para `localhost:8080`, e no compose quem faz isso é o nginx. Não há CORS no caminho normal.
- **nginx com `proxy_buffering off`** e `proxy_read_timeout 1h` em `/api/`. Sem isso, as mensagens SSE ficariam presas no buffer do proxy.
- **Reconexão que nunca desiste**: o `EventSource` só reconecta sozinho depois de erros de rede. Se uma tentativa recebe uma resposta não-200 (como um 502 com o WebServer reiniciando), ele fecha de vez. O hook detecta `CLOSED` e abre outro em 3 s com `?last_event_id=`.
- **Animações em CSS** (keyframes), disparadas só por eventos ao vivo. Snapshots e recargas não animam.

**Consequências:** poucas dependências (React, Vite, TypeScript, Vitest) e código fácil de seguir. Com mais telas ou cache de dados compartilhado entre elas, valeria adotar um router e uma lib de dados.
