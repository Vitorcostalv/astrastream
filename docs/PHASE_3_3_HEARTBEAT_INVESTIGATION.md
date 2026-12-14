# Fase 3.3: heartbeat e contenção na mesma partição

**Aprovação Windows bloqueada: 2/5 no PR e 0/5 no push.** PR #3, base `7418c2f10cdccacfd0e8433e9f551620a11f78ec`. Sem merge, Fase 4 ou alterações de formato, temporizadores, consenso e durabilidade.

## Hipótese e instrumentação

Uma resposta autenticada pode chegar ao líder enquanto outro trabalho detém o monitor da mesma partição. Enquanto `reply` espera ou processa, a rota grupo/peer permanece ocupada. Um novo AppendEntries nessa rota só pode ser enviado depois da resposta anterior ser processada. Em paralelo, o tick também pode esperar pelo monitor. Separar essas duas esperas é mais informativo que atribuir todo intervalo sem heartbeat ao slot ocupado.

O hook é interno e desativado na inicialização normal. Nas JVMs de teste, uma fila circular guarda os últimos 14 mil pontos por processo. A saída TSV guarda UTC, nanoTime local, nó, grupo, partição, peer, sequência local do emissor, termo, papel quando conhecido sob o monitor, operação, índice anterior/final, fase, duração, porta efêmera e thread. A correspondência entre processos usa a porta efêmera de origem vista pelos dois lados da conexão loopback (mais nós, grupo, termo e índices), sem alterar o protocolo. Não subtraia nanoTime entre JVMs. Fases antes de adquirir o monitor usam o termo da solicitação e deixam o papel local desconhecido; as fases protegidas registram o termo/papel atual.

- Scheduler: tick programado, início, aquisição do monitor, término, desvio do horário e skips com idade do slot. O trace contém o intervalo bruto entre solicitações; o diagnóstico resume os ticks atrasados ao menos um período. `INFLIGHT_RELEASED` é registrado imediatamente antes da liberação atômica, depois da resposta.
- TCP: conexão, challenge, codificação/escrita, espera do frame, decode final, total e junção por porta. No receptor, a leitura do frame inclui validação CRC/HMAC, seguida de parse, aquisição do monitor, tratamento, escrita e total. O intervalo de leitura da resposta não equivale à latência física da rede.
- Resposta: chegada do TCP, tentativa de aquisição, aquisição real do mesmo monitor e término, sem trocar a implementação do monitor. ThreadMXBean identifica dono e ambas as pilhas no teste controlado; JFR acrescenta o dono anterior nos eventos longos que o registram, além de monitor, FileForce e SocketRead. Os registros completos de falhas da carga vão para o artefato Surefire.

## Reprodução controlada

Cinco cenários, cada um com três processos Java 21, duas partições e clientes executados por um pool de oito threads. Usa tempos padrão de produção. Uma resposta legítima de heartbeat é pausada **depois** da chegada do TCP. A seguir o teste prende o monitor da partição 0, deixa o worker avançar até tentar adquiri-lo, confere o dono e `inFlight=true`, e exige uma publicação bem-sucedida na partição 1 enquanto a partição 0 está presa. Libera a partição 0 e confere valores e offsets nas três réplicas. Gates existem apenas nos filhos de teste: monitor direto, append persistido, commit persistido, projeção persistida e resposta de outro peer.

Amostra local Ubuntu/loopback, projeção já persistida, nó 1 → 3, grupo/partição 0, termo 1, sequência 37, índice anterior/final 2, porta 60874:

| UTC | Evento |
| --- | --- |
| 19:54:53.670881 | Emissor escreveu heartbeat |
| 19:54:53.672308 | Follower aceitou o mesmo heartbeat |
| 19:54:53.672741 | Resposta recebida |
| 19:54:53.712940 | Worker começou a esperar pelo monitor após a liberação do gate de resposta |
| 19:54:53.765655 | Monitor adquirido (aprox. 52,7 ms de espera) |
| 19:54:53.765660 | Processamento da resposta terminou |
| 19:54:53.765661 | Liberação do slot registrada |
| 19:54:53.766948 | Próximo AppendEntries enviado; intervalo de 96,1 ms |

Thread bloqueada: `astra-peer-tx-4`; dona: `astra-peer-tx-1`, monitor `RaftGroup`. Não houve outro envio nessa rota entre a resposta e a liberação. Amostras locais observadas nas outras operações (espera / intervalo, ms): monitor **50,0 / 108,8**; append **46,3 / 110,5**; commit **32,0 / 108,4**; reply **28,1 / 70,4**. São amostras com gate artificial que demonstram o mecanismo, não latências esperadas em produção.

## O que está provado e o que falta

**Provado no experimento:** mesmo com o TCP saudável, aguardar o monitor de uma partição mantém uma rota ocupada e atrasa o próximo contato; a outra partição consegue confirmar. **Não provado para as falhas naturais do Windows:** que essa espera, e não o tempo de processamento durável remoto, o bloqueio do tick ou outra causa, disparou cada eleição. A correção anterior entre partições continua; a regra de uma réplica em voo por rota não foi relaxada. Limpar a flag antes de `reply` mudaria a ordem observável de processamento e não é uma correção adotada.

A regressão adicional entrega resposta duplicada e recusa atrasada sem permitir recuo de índice já confirmado. As regressões anteriores de quorum, minoria, recuperação, troca de líder e durabilidade continuam habilitadas. A CI executa a mesma carga completa de 10 mil publicações, oito clientes, duas partições e três nós, com failover planejado e verificação de 30 mil registros; são cinco tentativas Windows e uma Linux. A comparação Windows/Linux com o trace dessa execução está abaixo.

## Resultado da CI e correlação natural

Código testado: `2373649042e05f447c06f87940691c5078af9925`. [Linux](https://github.com/Vitorcostalv/astrastream/actions/runs/49378607345/job/151970748363): 113 testes, Compose e uma execução de carga aprovados. [Windows do PR](https://github.com/Vitorcostalv/astrastream/actions/runs/49378607345/job/151970748848): **2/5**. [Windows do push](https://github.com/Vitorcostalv/astrastream/actions/runs/49378591953/job/151970695580): **0/5**, execução separada da mesma revisão. Ambas as baterias Windows passaram nos cinco casos controlados. Toda tentativa incompleta rejeitou uma publicação com `leader=unknown` na primeira onda, antes da parada planejada; isso não prova perda de eventos confirmados.

| CI / tentativa | ACKs | Leituras lógicas / réplicas | Média / p95 / p99 (ms) | Erros / timeouts | Recuperação / total (ms) |
| --- | ---: | --- | --- | --- | --- |
| Linux | 10.000 | 10.000 / 30.000 | 51,758 / 70,989 / 73,236 | 0 / 0 | 2.267,811 / 81.586,982 |
| Windows PR 1–3 | 1.337 / 4.343 / 4 | — | — | primeira rejeição encerrou cada tentativa | — |
| Windows PR 4 | 10.000 | 10.000 / 30.000 | 317,285 / 438,264 / 622,500 | 0 / 0 | 1.876,957 / 484.834,277 |
| Windows PR 5 | 10.000 | 10.000 / 30.000 | 299,053 / 422,210 / 460,265 | 0 / 0 | 1.771,782 / 466.536,134 |
| Windows push 1–5 | 2.713 / 2.478 / 578 / 7 / 21 | — | — | primeira rejeição encerrou cada tentativa | — |

### Windows PR, tentativa 1: resposta já entregue, mas o líder ainda processava o commit

[TSVs Surefire](https://github.com/Vitorcostalv/astrastream/actions/runs/49378607345/artifacts/16805710457), grupo/partição **1**, rota **1 → 3**, termo **1**, sequência **2085**, índices **665 → 667**, porta **54116**. A publicação rejeitada nessa tentativa também era da partição 1.

| UTC | Registro |
| --- | --- |
| 19:58:18.234398 | Líder enviou AppendEntries. |
| 19:58:18.868686 | Nó 3 aceitou esse AppendEntries. |
| 19:58:18.869595 | Líder leu o frame TCP, 635,6 ms após o envio. |
| 19:58:18.870108 | `astra-peer-tx-3` adquiriu o monitor da partição no líder. Espera: **2,3 µs**. |
| 19:58:20.696003 | Nó 3 tornou-se candidato no termo 2, **1.826,7 ms** depois do último AppendEntries aceito. |
| 19:58:20.996075 | `reply` terminou após **2.126,0 ms** sob o monitor e o slot foi liberado. Não houve novo envio nessa rota/termo antes da eleição. |

No líder, o JFR registrou `FileChannelImpl.force → RaftDisk.atomic/save → RaftGroup.commit/advance/reply` com **1.355,5 ms**, começando na mesma janela. O TSV identifica a thread que detinha o monitor. O agregado JFR publicado não contém o identificador da rota, então não atribuímos toda a duração de `reply` a esse único `force`. A contenção observada não foi espera **para entrar** em `reply`; foi trabalho **dentro** do monitor com o slot ainda ocupado. Na outra rota desse mesmo grupo (1 → 2, #2087, porta 54118), a leitura TCP expirou com 1.001,9 ms, o receptor terminou a aceitação logo depois e o slot ficou registrado como ocupado por 2.976,9 ms. O nó 2 também iniciou eleição antes da liberação. `RECEIVE_ACCEPTED` é a conclusão do processamento, não o instante em que `append` renova o prazo eleitoral; o temporizador é renovado antes das escritas.

### Windows PR, tentativa 2: atraso no líder e na aquisição do monitor do seguidor

Na partição 0, termo 1, o nó 3 aceitou #6382 (1 → 3, porta 50951) às 20:03:23.179061 UTC. A resposta levou 141,4 ms para chegar ao líder, e `reply` levou mais 768,4 ms. Após a liberação do slot passaram cerca de 1.320 ms até o envio de #6389 (porta 50959). Esse pacote já estava validado no nó 3 às 20:03:25.268108, mas aguardou **950,1 ms** pelo monitor. Quando o atendimento começou, o nó já estava no termo 2, e o pacote do termo 1 foi rejeitado. Do último AppendEntries aceito ao início da eleição foram **3.039,1 ms**. O evento de JFR de outro peer/grupo não basta para identificar o dono desse monitor no intervalo inteiro.

Na tentativa 3, o maior intervalo reportado (2.159,9 ms, partição 0, #134 → #139) não explica a rejeição inicial da partição 1. Na rota afetada 1 → 3, partição 1, #136 (porta 51254), houve 1.001,9 ms de espera até o erro TCP; o receptor ainda concluiu a aceitação antes da eleição. O slot só liberou após a eleição, e o JFR registrou 1.038,4 ms em `rpcFailed`, com `astrastream-storage-2` como dono anterior. Esse agregado é compatível com o intervalo de #136, mas não prova que a mesma thread deteve o monitor por toda a espera.

**Decisão:** não aprovar a Fase 3.3. Já há atraso correlacionado à eleição na rota e partição certas, com mecanismos diferentes, inclusive trabalho durável sob o monitor e espera no receptor. Liberar `inFlight` antes de `reply` não resolve o bloqueio do tick/receptor nem foi demonstrado seguro. Próximo teste focado: medir entrada/saída do `force`, renovação do prazo e tempo de aquisição do monitor, na mesma rota e sequência, para isolar a parte de disco da espera do tick e do receptor. Sem mudanças em Raft, durabilidade, prazos ou retries; sem merge e sem Fase 4.
