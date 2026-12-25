# Fase 3.2: estabilidade no Windows

**Status: bloqueio reproduzido.** O PR #3 continua sem merge. A Fase 4 não foi iniciada. Nenhuma regra de consenso, política de persistência, quantidade de clientes/eventos ou prazo de produção foi alterado nesta etapa.

## Evidência anterior à instrumentação

- No [Windows com o commit 8c4b73b](https://github.com/Vitorcostalv/astrastream/actions/runs/49349218790/job/151865512533), a primeira onda parou em 348 confirmações. Os offsets mais altos eram 172 e 174. A coleta concorreu com o encerramento dos filhos, por isso as recusas ao consultar as portas não demonstram que os processos haviam morrido sozinhos.
- No [Windows com 4cf4e1b](https://github.com/Vitorcostalv/astrastream/actions/runs/49352507796/job/151877348032), a falha reapareceu em 2.628 confirmações. A coleta de estado confirmou que a partição 0 mudou do nó 1 para o nó 3 no termo 2; a partição 1 manteve o nó 2 no termo 1. Houve timeouts de leitura nos sockets de peers antes da falha. O runner Linux passou nos 102 testes e no [Compose com três containers](https://github.com/Vitorcostalv/astrastream/actions/runs/49352507796/job/151877347536).
- A causa raiz ainda não está isolada. O erro `NOT_LEADER` é consistente com o nó anterior perder a liderança e não é evidência de perda dos eventos confirmados. Essa execução interrompida também não comprova a convergência final de todos os eventos.

## Auditoria de comunicação e concorrência

| Componente | Comportamento inspecionado |
| --- | --- |
| `PeerNetwork` | Um socket TCP por RPC, com desafio e uma resposta. A recepção usa quatro threads e fila de 28. Sockets recusados pela fila fecham; socket, listener e pool têm caminhos de fechamento. A falha de um socket não encerra o broker. Nenhuma evidência de esgotamento de portas foi encontrada nos logs anteriores. |
| `ClusterNode` | Na referência, um scheduler percorre todas as partições; há oito threads de saída, fila de 32, no máximo um RPC em voo por par partição/peer. Uma espera no monitor de uma partição também pode atrasar o agendamento das outras; é uma hipótese a confrontar com a pilha e a duração medidas, não causa confirmada. |
| `RaftGroup` | Persistência e aplicação ocorrem sob o monitor do grupo. `FileChannel.force`, fila e obtenção do monitor podem compor o tempo da resposta. Um timeout de leitura no emissor não distingue rede lenta de processamento demorado no receptor. |
| `BrokerServer` | Netty limita a leitura por canal e usa contagem de fila limitada para deslocar operações de serviço do event loop para workers. O event loop programa e devolve a resposta; não há prova de bloqueio de event loop ou deadlock nos resultados anteriores. |

## Instrumentação e reprodução

Os filhos de teste registram PID, Java/SO, portas pública e de peer, saída padrão e stderr separados, exceções não capturadas, saída forçada ou inesperada e código de saída. Antes de abrir a conexão de diagnóstico, o pai verifica se o processo ainda está vivo. O estado retornado pelo broker distingue socket respondendo de grupo ou líder indisponível.

O JFR é ligado apenas nos filhos de carga, com histórico limitado a três minutos/16 MiB. Registra forças de arquivo a partir de 1 ms, leituras de socket e contenção de monitor a partir de 25 ms, e GC. O log inclui máximos, percentis dos eventos **acima desses cortes** e pilhas dos maiores eventos. As tentativas/respostas/erros de RPC e o intervalo máximo entre AppendEntries são amostrados por destino/grupo; não são contadores globais de portas do SO. CPU é tempo acumulado do processo, a memória informada é heap usado (não RSS), e deadlock indica o resultado da consulta naquele instante. Durar mais no Windows não demonstra por si só defeito no Raft.

`mvn -B -ntp clean verify` executa 1/2/4/8 clientes em cargas diagnósticas de 128 eventos e 10 mil eventos com oito clientes, duas partições e três JVMs independentes. O caso completo executa cinco invocações no Windows e uma no Linux. Cada invocação usa novos diretórios, mantém a troca planejada de líder, e exige ACK, offsets únicos e convergência byte a byte das três réplicas. Uma eleição não planejada que recuse a publicação reprova a execução; o teste não repete a publicação.

## Resultados da rodada instrumentada de referência

Commit `948ac8e84b71cb6704fab6b2054a900cd7cbd222`, [CI Linux](https://github.com/Vitorcostalv/astrastream/actions/runs/49357257941/job/151894361432) e [CI Windows](https://github.com/Vitorcostalv/astrastream/actions/runs/49357257941/job/151894361699). Java 21.0.13.1+2 LTS, quatro CPUs visíveis nos dois casos, ext4 no Linux e NTFS no Windows.

| SO / execução | ACKs | Resultado | Latência de publicação média / p95 / p99 | Failover até leitura de quorum |
| --- | ---: | --- | --- | ---: |
| Linux 1 | 10.000 | 30.000 registros verificados; 106 testes e Compose aprovados | 58,8 / 98,4 / 234,7 ms | 1.766,7 ms |
| Windows 1 | 150 | Recusa antes da queda; partições em termo 2 na coleta | — | — |
| Windows 2 | 4.076 | Recusa antes da queda; partições em termo 2 no nó anterior | — | — |
| Windows 3 | 10.000 | 30.000 registros verificados | 521,0 / 960,7 / 1.456,4 ms | 2.122,9 ms |
| Windows 4 | 10.000 | 30.000 registros verificados | 555,2 / 1.159,7 / 1.688,5 ms | 2.538,4 ms |
| Windows 5 | 1.451 | Recusa antes da queda; partição 1 em termo 2, partição 0 em termo 1 | — | — |

As duas execuções completas no Windows não tiveram duplicatas, perda de ACKs ou timeouts de cliente. Nos três casos que falharam, todos os processos estavam vivos, o endpoint de status respondeu e os snapshots registraram zero deadlocks. Não houve convergência final aferida nessas três execuções. Os 27 testes do Storage Engine e os 50 do Broker passaram nos dois sistemas. O Cluster teve 29/29 no Linux e 30/33 no Windows.

As cargas menores confirmaram 128 eventos em todos os casos, sem recusa. p95 no Linux: 54,6 / 70,4 / 39,4 / 52,4 ms com 1 / 2 / 4 / 8 clientes. p95 no Windows: 238,3 / 445,8 / 763,4 / 1.070,6 ms. Os cenários diferem na distribuição entre partições (com um cliente, só a partição 0 recebe eventos); não são uma curva calibrada de saturação.

### Mecanismo observado

Na tentativa Windows 2, às 18:20:19.351 UTC, uma thread de agendamento começou a esperar o monitor em `RaftGroup.tick` por **2.704 ms**. Na mesma janela houve forças duráveis de **1.534 ms** em `RaftDisk.append` e **1.704 ms** na projeção da réplica, além de outro agendador bloqueado por **2.465 ms** em `RaftGroup.request`. Às 18:20:21.384 ocorreu a recusa. O agendamento original é sequencial: não há como o nó despachar as próximas tarefas de outra partição enquanto espera o monitor desta. O contraste Linux apresentou máximo observado de **338 ms** de monitor do scheduler, **355 ms** de força e **359 ms** de leitura de socket. São amostras limitadas e não isolam a causa de latência do NTFS, nem provam que toda eleição seja causada por contenção entre partições.

A medida de rede é tempo total aguardando a resposta do serviço no mesmo host, não latência física de rede. A existência de timeout no emissor não demonstra defeito em sockets.

### Correção pontual e regressão

O teste `blockedPartitionMonitorDoesNotPreventAnotherPartitionFromReplicating` bloqueia o monitor da partição 0 no nó que lidera a partição 1, observa a thread de agendamento efetivamente bloqueada e publica um evento na partição 1. Com o scheduler antigo o quorum não responde a essa publicação. A correção dá a cada partição uma tarefa periódica independente em um pool de tamanho limitado pelo número de partições (máximo de 16). Mantém o atraso fixo por partição, uma única tarefa por grupo, o limite de RPCs em voo, os prazos e todas as escritas duráveis. O teste exige ACK enquanto a primeira partição segue bloqueada e confirma o valor nas três réplicas depois.

Essa correção elimina o bloqueio cruzado demonstrado, não elimina contenção ou disco lento dentro de uma mesma partição. Ainda é necessário obter a bateria Linux/Compose e cinco execuções completas no Windows com a correção; o resultado 2/5 da referência não aprova a fase.

## Revalidação com o agendamento isolado

Commit de código `5980bd88c597fbd8a952096acd0b74369f3afc5e`. [Linux do PR](https://github.com/Vitorcostalv/astrastream/actions/runs/49366821428/job/151928674274): 107 testes e Compose aprovados; 10.000 eventos confirmados, 30.000 registros lidos nas três réplicas, p95 de 74,869 ms e 2.184,436 ms da queda planejada à leitura com quorum. O Linux do push também passou.

| Tentativa | [Windows do PR](https://github.com/Vitorcostalv/astrastream/actions/runs/49366821428/job/151928674700) | [Windows do push](https://github.com/Vitorcostalv/astrastream/actions/runs/49366802907/job/151928608284) |
| --- | --- | --- |
| 1 | Recusa após 4.284 ACKs | Recusa após 4.655 ACKs |
| 2 | Recusa após 1.655 ACKs | Recusa após 44 ACKs |
| 3 | Recusa após 12 ACKs | 10.000 ACKs, p95 428,633 ms |
| 4 | Recusa após 12 ACKs | 10.000 ACKs, p95 407,870 ms |
| 5 | 10.000 ACKs, p95 770,251 ms | 10.000 ACKs, p95 432,859 ms |

As quatro execuções concluídas nas duas baterias validaram 30.000 registros nas réplicas, sem offsets duplicados nem perda de registros confirmados. As seis recusas foram `NOT_LEADER` antes da queda planejada. As cargas menores do PR confirmaram 128 eventos em cada cenário; p95 de 91,994 / 182,305 / 434,042 / 761,873 ms (1/2/4/8 clientes). As corridas do PR e push são independentes; não foram agregadas como uma aprovação nem comparadas como benchmark controlado.

No PR, tentativa 3, um worker esperou **2.255 ms** pelo monitor em `RaftGroup.reply`; o agendador aguardou **2.912 ms** em `RaftGroup.tick` e o intervalo máximo entre envios da partição 1 foi **2.892 ms**. Esses eventos confirmam contenção mesmo com agendamento separado, mas os agregados não identificam qual espera disparou uma eleição específica. Na tentativa 4, a partição 0 manteve quorum no termo 1 quando a partição 1 já estava no termo 3 sem líder conhecido. Isso é compatível com o isolamento funcionando, mas não demonstra disponibilidade dentro de cada partição.

**Parecer: sem aprovação de estabilidade no Windows.** O teste controlado comprova a correção do bloqueio cruzado; ela não resolve toda a instabilidade. Para isolar o próximo gargalo, correlacionar por rota e termo a conclusão do socket, a entrada/saída de `RaftGroup.reply`, a liberação de `inFlight` e a última mensagem aceita pelo seguidor. Não antecipar a liberação do guard sem preservar ordenação. Não aumentar prazos nem acrescentar retries automáticos. O PR e a Fase 4 continuam bloqueados. Esta atualização do relatório não altera código; os resultados acima referem-se ao commit de código identificado, não a uma nova execução.
