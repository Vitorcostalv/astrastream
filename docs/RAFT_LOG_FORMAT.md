# Formato persistente do Raft Log (v1)

Cada partição configurada tem um grupo e dois armazenamentos independentes:

```text
group-N/
  term-vote-commit      # Termo, voto e índice de commit confirmado
  raft.log             # Comandos candidatos ao consenso, inclusive sufixo não confirmado
  events/              # Storage Engine da Fase 1, somente eventos confirmados
```

Inteiros big-endian. Índices Raft iniciam em 1; índice 0/termo 0 é a sentinela. O Raft Log usa: magic/version i32 `ARL1`, tamanho do comando i32, índice i64, termo i64, CRC32C do cabeçalho i32, bytes do comando e CRC32C final sobre cabeçalho completo mais comando. Entrada vazia é no-op. Entrada de evento tem timestamp i64, tamanhos de chave e valor i32 (−1 para chave nula), e bytes. O limite de chave + valor é 1 MiB.

`term-vote-commit` tem magic/version i32 `ARS1`, termo i64, voto i32 (0 é nenhum), commit i64 e CRC32C i32. É gravado em arquivo temporário, forçado e substituído com rename atômico no mesmo diretório. O Raft Log é forçado antes do ACK; só o sufixo não confirmado pode ser truncado. Cabeçalho completo inválido, CRC inteiro inválido, estado ausente com log não vazio ou commit além do último registro recuperável causam falha explícita.

A projeção consumida usa **o formato da Fase 1 sem alteração**, com um envelope de aplicação no value: 8 bytes de timestamp do líder, seguidos pelo valor original. A chave permanece separada. FETCH remove o envelope e retorna o timestamp lógico replicado. O offset começa em zero e conta somente eventos, nunca os no-ops.
