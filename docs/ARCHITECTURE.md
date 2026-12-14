# Arquitetura

O módulo Maven `storage-engine` não tem dependências de execução. JUnit e JaCoCo só participam da verificação. `StorageEngine.open` cria uma instância para um diretório dedicado a um único log.

| Pacote | Responsabilidade |
| --- | --- |
| `api` | Contrato do motor, registro com cópias defensivas e CLI local |
| `config` | Limites, diretório e política de sincronização |
| `core` | Abertura, trava, offsets, leitura, escrita, rotação e fechamento |
| `codec` | Estrutura binária, validação de tamanhos, CRC32C e I/O posicional |
| `segment` | Caminhos e metadados de cada par log/índice |
| `index` | Busca de piso e persistência/reconstrução do índice esparso |
| `recovery` | Descoberta, verificação e recuperação na inicialização |
| `exception` | Erros explícitos de limite, corrupção e exclusividade |

`append` codifica um registro inteiro antes de alocar um offset visível. Se não couber no segmento atual, força o log atual e abre um novo segmento no offset desse registro. O offset só avança no estado público depois que a operação de escrita e a sincronização pedida terminam.

`readFrom` captura um intervalo consistente enquanto mantém a trava de leitura. Localiza o segmento pelo maior offset-base que não excede o pedido, acha a entrada de índice mais próxima e decodifica a partir da posição encontrada. Ao chegar ao fim, segue para o próximo segmento. Leituras usam canais de leitura independentes, sem disputar o cursor de arquivo. Leitores podem operar juntos; escrita, sincronização e fechamento são exclusivos.

A trava `.storage.lock` é mantida por todo o tempo em que a instância está aberta. Ela impede outro motor cooperante, na mesma JVM ou em outro processo, de manipular o mesmo diretório. O arquivo não é excluído ao fechar. Não o remova manualmente, não abra o diretório com ferramentas que alteram os logs e não use armazenamento remoto com semântica de locking desconhecida.
