# Fase 3.2: estabilidade no Windows

**Status: investigação.** O PR #3 continua sem merge. A Fase 4 não foi iniciada. Nenhuma regra de consenso, política de persistência, quantidade de clientes/eventos ou prazo de produção foi alterado nesta etapa.

## Evidência anterior à instrumentação

- No [Windows com o commit 8c4b73b](https://github.com/Vitorcostalv/astrastream/actions/runs/49349218790/job/151865512533), a primeira onda parou em 348 confirmações. Os offsets mais altos eram 172 e 174. A coleta concorreu com o encerramento dos filhos, por isso as recusas ao consultar as portas não demonstram que os processos haviam morrido sozinhos.
- No [Windows com 4cf4e1b](https://github.com/Vitorcostalv/astrastream/actions/runs/49352507796/job/151877348032), a falha reapareceu em 2.628 confirmações. A coleta de estado confirmou que a partição 0 mudou do nó 1 para o nó 3 no termo 2; a partição 1 manteve o nó 2 no termo 1. Houve timeouts de leitura nos sockets de peers antes da falha. O runner Linux passou nos 102 testes e no [Compose com três containers](https://github.com/Vitorcostalv/astrastream/actions/runs/49352507796/job/151877347536).
- A causa raiz ainda não está isolada. O erro `NOT_LEADER` é consistente com o nó anterior perder a liderança e não é evidência de perda dos eventos confirmados. Essa execução interrompida também não comprova a convergência final de todos os eventos.

## Auditoria de comunicação e concorrência

| Componente | Comportamento inspecionado |
| --- | --- |
| `PeerNetwork` | Um socket TCP por RPC, com desafio e uma resposta. A recepção usa quatro threads e fila de 28. Sockets recusados pela fila fecham; socket, listener e pool têm caminhos de fechamento. A falha de um socket não encerra o broker. Nenhuma evidência de esgotamento de portas foi encontrada nos logs anteriores. |
| `ClusterNode` | Um scheduler percorre todas as partições, oito threads de saída, fila de 32, no máximo um RPC em voo por par partição/peer. Uma espera no monitor de uma partição também pode atrasar o agendamento das outras; é uma hipótese a confrontar com a pilha e a duração medidas, não causa confirmada. |
| `RaftGroup` | Persistência e aplicação ocorrem sob o monitor do grupo. `FileChannel.force`, fila e obtenção do monitor podem compor o tempo da resposta. Um timeout de leitura no emissor não distingue rede lenta de processamento demorado no receptor. |
| `BrokerServer` | Netty limita a leitura por canal e usa contagem de fila limitada para deslocar operações de serviço do event loop para workers. O event loop programa e devolve a resposta; não há prova de bloqueio de event loop ou deadlock nos resultados anteriores. |

## Instrumentação e reprodução

Os filhos de teste registram PID, Java/SO, portas pública e de peer, saída padrão e stderr separados, exceções não capturadas, saída forçada ou inesperada e código de saída. Antes de abrir a conexão de diagnóstico, o pai verifica se o processo ainda está vivo. O estado retornado pelo broker distingue socket respondendo de grupo ou líder indisponível.

O JFR é ligado apenas nos filhos de carga, com histórico limitado a três minutos/16 MiB. Registra forças de arquivo a partir de 1 ms, leituras de socket e contenção de monitor a partir de 25 ms, e GC. O log inclui máximos, percentis dos eventos **acima desses cortes** e pilhas dos maiores eventos. As tentativas/respostas/erros de RPC e o intervalo máximo entre AppendEntries são amostrados por destino/grupo; não são contadores globais de portas do SO. CPU é tempo acumulado do processo, a memória informada é heap usado (não RSS), e deadlock indica o resultado da consulta naquele instante. Durar mais no Windows não demonstra por si só defeito no Raft.

`mvn -B -ntp clean verify` executa 1/2/4/8 clientes em cargas diagnósticas de 128 eventos e 10 mil eventos com oito clientes, duas partições e três JVMs independentes. O caso completo executa cinco invocações no Windows e uma no Linux. Cada invocação usa novos diretórios, mantém a troca planejada de líder, e exige ACK, offsets únicos e convergência byte a byte das três réplicas. Uma eleição não planejada que recuse a publicação reprova a execução; o teste não repete a publicação.

## Resultados da rodada instrumentada

A conclusão requer as cinco execuções Windows, a suíte Linux e o smoke Linux Compose no mesmo commit, ou um registro explícito dos casos que falharem. Os logs do Actions e os relatórios Surefire são a fonte dos resultados; nenhuma aprovação desta rodada é presumida.
