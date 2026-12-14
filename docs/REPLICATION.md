# Replicação e protocolos

O cliente da Fase 2 fala normalmente com qualquer porta pública, mas deve direcionar PRODUCE e FETCH consistente ao líder da partição. Um follower devolve `NOT_LEADER` (15) e `leader=<id>` ou `leader=unknown`; não encaminha e não faz append independente. Um líder que não confirma no prazo devolve `QUORUM_UNAVAILABLE` (16). A chave usa o mesmo hash da Fase 2; sem chave, round-robin local escolhe a partição. Para diagnóstico ou roteamento previsível, informe partição explicitamente no cliente Java.

FETCH (opcode 6) usa os mesmos bytes da Fase 2, agora com a barreira de quorum no modo cluster. FETCH_LOCAL (7) usa os mesmos payloads e retorna somente os eventos já aplicados localmente, **possivelmente desatualizados**. GROUP_STATUS (8) recebe nome UTF-8 u16 + partição i32. Corpo da resposta de sucesso após o status u16: nó i32, papel string, termo i64, líder i32 (0 desconhecido), commit/applied/último índice i64, quorum recente i32, eleições/votos/entradas replicadas/erros/latência em micros/atraso i64 nessa ordem.

## Porta privada

Cada conexão recebe um desafio aleatório de 32 bytes. Um único frame em cada direção: i32 comprimento após o prefixo, magic `ASRP` i32, versão 1 u8, opcode u8, origem u8, destino u8, grupo u16, payload, HMAC-SHA256 de 32 bytes e CRC32C i32. O HMAC cobre o desafio e os bytes de magic a payload, e o CRC cobre o corpo até o HMAC. Resposta usa opcode OR 0x80 e troca origem/destino. Comprimento total após prefixo limitado a aproximadamente 2 MiB. Inteiros big-endian.

| Opcode | Operação | Payload |
| ---: | --- | --- |
| 1 | RequestVote | termo i64, último índice i64, último termo i64 |
| 2 | AppendEntries | termo, índice anterior, termo anterior, commit, todos i64; quantidade u16; entradas (termo i64, tamanho i32, comando) |
| 3 | Heartbeat | AppendEntries vazio |
| 4 | NodeStatus | vazio |
| 5 | LeaderAnnouncement | mesmo payload e regras de AppendEntries; usado antes do primeiro ACK útil de cada peer no termo |

A resposta de voto ou append leva termo i64, sucesso u8, índice reconhecido i64 e primeiro índice conflitante conhecido i64. NodeStatus retorna o termo, marca sucesso e usa os dois últimos campos para commit e líder conhecido. Anúncio não dá prerrogativa além de AppendEntries. O líder tenta novamente com nextIndex reduzido se o prefixo não bate. Um peer atrasado converge com batches de até 16 entradas limitadas por bytes.
