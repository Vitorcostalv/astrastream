# Broker: arquitetura da Fase 2

O módulo `broker` usa Netty NIO 4.1 e depende do módulo Maven `storage-engine`, sem alterações no motor aprovado na Fase 1. O núcleo abre um `StorageEngine` por partição, sempre com `SyncPolicy.ALWAYS`. Os registros mantêm o formato da Fase 1.

1. Netty aceita TCP, verifica o comprimento do frame e separa transmissões fragmentadas ou agrupadas.
2. Um executor fixo e limitado para trabalho processa o protocolo, metadados e chamadas ao armazenamento. Nenhum append, scan ou force executa no event loop.
3. `PRODUCE` seleciona uma partição e só prepara a confirmação após `append()` retornar e ler o timestamp persistido. Após receber erro de transporte, o produtor não sabe se o registro foi gravado: o cliente não repete a operação automaticamente.
4. `FETCH` consulta um offset explícito; o cliente é dono da posição de consumo. Cada partição protege o high watermark e a leitura com uma trava de leitura/escrita própria.
5. A resposta volta à conexão com seu identificador de correlação. Pedidos aceitos na mesma conexão são processados e respondidos em ordem; conexões diferentes podem trabalhar em paralelo.

O ciclo de vida é `STARTING → RUNNING → STOPPING → STOPPED`. Uma abertura inválida ou erro no bind impede a disponibilidade. No encerramento o servidor fecha o listener, não inicia novos trabalhos, drena os que já entraram no executor e fecha as conexões, os loops e todas as partições. Não interrompe I/O de persistência para respeitar um prazo de rede. Um cliente que não lê sua resposta pode perder a confirmação mesmo durante um shutdown normal.

## Limites operacionais

Por padrão: loopback, porta 9092, frame de 8 MiB, registro de até 4 MiB incluindo overhead do armazenamento, segmento de 64 MiB, quatro workers, fila de 16 trabalhos, 32 conexões, inatividade de 30 s, prazo de 15 s para montar um frame ou executar/escrever uma requisição, FETCH de até 256 registros e 4 MiB de corpo de registros. Conexão TCP do **cliente** tem prazo de 5 s por padrão e leitura de resposta com 20 s de inatividade. `BrokerConfig` permite ajustar o servidor; `BrokerClient` permite ajustar seus prazos e limite de frame.

Ao entrar um pedido, o servidor desativa leitura automática enquanto aquela conexão trabalha. Até 16 pedidos já recebidos e até um frame máximo em bytes podem aguardar por conexão; ultrapassar esse limite fecha a conexão. A fila de trabalho global, quando cheia, responde `OVERLOADED`. Limite de conexões ou comprimento de frame inválido fecham o socket. Os bytes processados por requisição e os lotes são limitados, mas o uso de memória também depende de quantas conexões e workers o operador habilita. Não há uma garantia de throughput nem de latência.

**Não exponha este broker na Internet.** Não há autenticação, TLS, autorização por tópico, retenção, replicação, Consumer Groups ou exactly-once. O padrão é `127.0.0.1`; qualquer bind não local precisa ser configurado deliberadamente em ambiente isolado.
