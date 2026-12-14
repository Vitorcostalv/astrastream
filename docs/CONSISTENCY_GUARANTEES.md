# O que o cluster garante e o que fica fora

Para o modelo de três membros estáticos cooperantes, um PRODUCE só responde SUCCESS após dois registros do Raft Log estarem sincronizados e o evento estar aplicado duravelmente no Storage Engine do líder. Pode continuar com dois nós comunicando; não promete progresso com menos de dois. A partição antiga isolada não consegue confirmar escritas contra a maioria. A ordenação é por partição, não entre tópicos ou grupos.

O FETCH consistente do líder aguarda um **novo no-op do termo atual** ser confirmado e aplicado por quorum antes de ler a projeção. Isso é uma barreira conservadora e custa uma gravação Raft por leitura; não há lease nem atalhos com base em heartbeat recente. A operação falha se perde liderança/termo ou o quorum não é obtido no prazo. FETCH_LOCAL não passa pela barreira e só serve se o leitor tolera estado atrasado.

Persistência do estado do consenso e dos registros usa FileChannel.force(true). A substituição dos metadados requer rename atômico. Não há fsync portável de diretório pai nem validação diante de perda física de energia ou disco. Os testes cobrem falhas de processo e de comunicação, não provam formalmente todos os casos nem garantem disponibilidade absoluta. Não há exactly-once, snapshots, transações, mudança dinâmica de membership, catálogo dinâmico em cluster, compactação ou autenticação de clientes. Logs/projeções crescem continuamente; execute em um ambiente de desenvolvimento isolado.

## Phase 3.1 verification

An accepted announcement can advance the follower only through the verified prefix. A majority-durable event may survive a leader crash even if the client did not receive a reply; it must not be blindly retried. See the [hardening report](PHASE_3_HARDENING_REPORT.md).
