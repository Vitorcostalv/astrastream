# Relatório técnico: Fase 2

## Escopo entregue

Broker TCP local com seis operações binárias, tópicos de partições fixas, seleção explícita/por hash/round-robin, confirmação após persistência, consumidores por offset, controle de conexões e fila, cliente Java e CLI. O módulo `storage-engine` permaneceu intacto. O broker usa Netty 4.1.142.Final e Java 21.

| Verificação local | Resultado |
| --- | --- |
| Fase 1, sem alteração do núcleo | 27 testes aprovados, 91,02% das linhas |
| Broker: operações TCP, tópicos e carga concorrente | 20 testes aprovados |
| Broker: framing real, prazos, fila, shutdown e falha de processo | 12 testes aprovados |
| Broker: metadados, travas e falhas de disco | 11 testes aprovados |
| Broker: validação do cliente e CLI | 7 testes aprovados |
| Total da Fase 2 | 50 aprovados, zero falhas e zero ignorados |
| Cobertura do broker | 613/643 linhas (95,33%), 303/386 ramos (78,50%) |

`mvn clean verify` executa os dois módulos, gera os relatórios e impõe a meta de 85% de linhas no broker sem exclusões. [Resultados da CI Linux/Windows e artefatos de cobertura](https://github.com/Vitorcostalv/astrastream/actions/workflows/ci.yml). Locais: `{storage-engine,broker}/target/surefire-reports/` e `{storage-engine,broker}/target/site/jacoco/`. A CLI também foi validada a partir do JAR final em processos separados: ping, criação de três partições, publicação e leitura do byte a byte, com continuação em 1.

## Evidências e decisões

- Oito clientes TCP publicaram **2.000 eventos** em duas partições. Cada offset confirmado ficou único na sua partição e foi lido, com os bytes corretos, após reiniciar.
- Um processo separado respondeu a 20 publicações e foi encerrado à força; os 20 registros reapareceram quando outro broker abriu o mesmo diretório.
- Um cliente desconectado depois do append e antes de receber a resposta deixou um registro legível. O cliente não tenta reenviar: perder a confirmação não diz se o evento foi gravado.
- A fila saturada devolveu OVERLOADED; outra conexão continuou operando depois que a fila drenou. Frames fragmentados e agrupados foram exercitados sobre TCP real. Uma falha de I/O durante uma gravação devolveu erro, sem confirmar o registro nem vazar caminhos.
- O orçamento de um FETCH é aplicado ao acumular os registros. Se o primeiro não couber, o broker retorna FETCH_LIMIT_TOO_SMALL e não avança o offset.

Nenhum resultado é teste de corte de energia ou benchmark de throughput. Esta versão é de nó único, sem TLS, autenticação, Raft, replicação, grupos de consumidores, retenção ou exactly-once. Veja [arquitetura](BROKER_ARCHITECTURE.md) e [protocolo](NETWORK_PROTOCOL.md) para configurar e rodar localmente.
