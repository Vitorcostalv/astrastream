# Fase 3.3: heartbeat e contenção na mesma partição

**Aprovação Windows pendente.** PR #3, base `7418c2f10cdccacfd0e8433e9f551620a11f78ec`. Sem merge, Fase 4 ou alterações de formato, temporizadores, consenso e durabilidade.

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

A regressão adicional entrega resposta duplicada e recusa atrasada sem permitir recuo de índice já confirmado. As regressões anteriores de quorum, minoria, recuperação, troca de líder e durabilidade continuam habilitadas. A CI executa a mesma carga completa de 10 mil publicações, oito clientes, duas partições e três nós, com failover planejado e verificação de 30 mil registros; são cinco tentativas Windows e uma Linux. A comparação Windows/Linux com esse trace e o parecer final dependem dessa execução exata.
