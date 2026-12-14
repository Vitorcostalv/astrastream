# Fase 3: arquitetura Raft do AstraStream

O cluster soma um módulo Maven independente sobre o broker TCP. Cada JVM abre um diretório próprio e mantém um grupo Raft separado por partição configurada. O motor da Fase 1 e o modo standalone da Fase 2 continuam disponíveis. O servidor TCP público reaproveita o Netty e os executores limitados do broker; o plano interno tem porta, framing, autenticação e executor próprios.

- **Eleição:** o follower espera um prazo aleatório. O candidato grava seu novo termo e voto antes de pedir votos. Só vence com dois votos distintos no mesmo termo; exige log pelo menos tão atualizado quanto o de quem vota.
- **Líder:** inicializa nextIndex/matchIndex e grava uma entrada vazia do novo termo. Replica entradas ou envia heartbeat vazio. Um anúncio de liderança só é um AppendEntries no termo do líder, sujeito ao mesmo teste de consistência. Termo superior visto no pedido ou resposta faz o nó recuar.
- **Follower:** só aceita AppendEntries quando índice e termo anteriores batem. Trunca exclusivamente o sufixo conflitante não confirmado, grava as novas entradas antes de responder e aplica até o menor entre o commit anunciado e o prefixo efetivamente verificado.
- **Quorum:** o líder só avança o commit por contagem em uma entrada do termo atual. Com três nós, seu log mais um ACK persistido de follower formam a maioria. O commit de uma entrada do termo atual também inclui o prefixo anterior.
- **Aplicação:** somente a parte confirmada do Raft Log vai para o Storage Engine. Respostas PRODUCE só saem depois do commit persistido e do append sincronizado na projeção local.

Cada grupo serializa mutações com seu próprio monitor. Trabalhos de disco ficam nos workers, no tick do grupo ou no executor de comunicação; não no event loop Netty. Duas RPCs por grupo podem avançar em paralelo (uma por destino). Cada requisição interna usa um socket TCP de prazo curto; não há pooling, snapshots, compactação nem pre-vote. Consulte [o artigo original do Raft](https://raft.github.io/) para as regras de eleição, commit e segurança usadas como referência.

## Diagnóstico

`status HOST PORT TÓPICO PARTIÇÃO` lê a visão local: papel, termo, líder conhecido, índices de commit/aplicação/log, eleições, votos observados ou concedidos, entradas recebidas pelo follower, erros de RPC, última latência de ACK e maior atraso de replicação conhecido no líder. `recentQuorum` indica contato recente bem-sucedido, **não** autoriza uma leitura consistente nem garante disponibilidade futura. Um líder isolado ainda pode aparecer como LEADER no termo antigo, mas não consegue confirmar novas operações.

## Phase 3.1 verification

ANNOUNCE is the first-contact variant of AppendEntries and may be empty or carry entries. It does not bypass prefix checks. Reads and writes still use a fixed majority of two out of three. See the [hardening report](PHASE_3_HARDENING_REPORT.md).
