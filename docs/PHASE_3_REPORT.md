# Relatório técnico: Fase 3

## Entrega

O AstraStream inicia três brokers independentes. Cada grupo Raft elege seu próprio líder, persiste termo/voto/commit, replica um Raft Log separado e aplica somente comandos confirmados ao Storage Engine. O cliente público da Fase 2 permanece utilizável. O modo standalone preserva todas as operações anteriores. O modo cluster usa tópicos configurados no bootstrap e distingue FETCH com barreira de quorum de FETCH_LOCAL potencialmente atrasado.

## Verificação local

| Conjunto | Resultado |
| --- | --- |
| Storage Engine, Fase 1 | 27 testes aprovados |
| Broker TCP, Fase 2 | 50 testes aprovados |
| Raft Log, integridade e projeção idempotente | 4 testes aprovados |
| Regras do Raft, voto, termos, commit, conflito e mensagens atrasadas | 5 testes aprovados |
| Cluster sobre TCP, isolamento, recuperação, autenticação e falhas injetadas | 3 testes aprovados |
| Três processos JVM, queda após quorum e antes da resposta | 1 teste aprovado |
| Total | **90 testes aprovados**, sem falhas ou ignorados |

- O teste em três JVMs matou à força o líder quando havia gravado e aplicado o evento do offset 1, antes do envio da resposta. O cliente perdeu a confirmação, o novo líder leu o evento e gravou o offset 2. O antigo líder voltou e exibiu os três offsets, sem duplicação.
- O teste TCP de partição isolou o líder antigo, fez a maioria confirmar outro valor e conferiu que o ramo não confirmado foi substituído na volta, sem surgir como evento consumível. A injeção em RPC usa seed 20261214 para perda, demora e repetição; o teste unitário separado entrega termo novo antes do antigo. Não se trata de manipulação de pacotes IP.
- O smoke dos JARs empacotados iniciou três JVMs com diretórios separados, observou um líder no termo 1 com quorum recente e leu o mesmo valor no offset 0 das três réplicas. A API diagnóstica expõe papel, termo, líder, índices, latência, atraso de replicação e contadores.
- O arquivo Compose declara volumes exclusivos e rede privada. A CI executa os testes em Linux e Windows; o smoke Compose é um passo adicional no Linux com artefatos e logs no [GitHub Actions](https://github.com/Vitorcostalv/astrastream/actions/workflows/ci.yml). A execução local dos JARs não depende de Docker.

## Limites

O código testa cenários de falha específicos: não mede capacidade ou disponibilidade absoluta, não promete resistência a corte de energia e não soluciona falhas bizantinas. Não há API de catálogo dinâmico no cluster, compactação, snapshots, autenticação de clientes, TLS, mudança dinâmica de membership, nem exactly-once. Confira [garantias](CONSISTENCY_GUARANTEES.md) e [execução](CLUSTER_MEMBERSHIP.md). Sem implementação da Fase 4.

## Phase 3.1 verification

The 90 original cases are the Phase 3 baseline; Phase 3.1 adds protocol, recovery, load and storage regressions without removing baseline tests. See the [hardening report](PHASE_3_HARDENING_REPORT.md).
