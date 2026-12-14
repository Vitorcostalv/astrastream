# Formato em disco: versão 1

Um par de arquivos `00000000000000000000.log` e `00000000000000000000.index` usa o offset-base do segmento em decimal de 20 posições. A ordem lexicográfica é a ordem dos offsets. Não existe prólogo de segmento. Um registro nunca cruza de um segmento para outro.

## Registro

Inteiros em big-endian. Offsets de byte abaixo são relativos ao começo do registro. Todos os comprimentos são em bytes.

| Byte | Largura | Campo |
| --- | ---: | --- |
| 0 | 4 | Magic `0x41535452` (ASCII ASTR) |
| 4 | 2 | Versão: 1 |
| 6 | 2 | Flags reservadas, devem ser 0 |
| 8 | 4 | Tamanho total, incluindo ambos os CRCs |
| 12 | 8 | Offset absoluto, inteiro não negativo |
| 20 | 8 | Timestamp Unix em milissegundos (relógio de parede, não define ordenação) |
| 28 | 4 | Tamanho da chave; −1 para chave nula, 0 para chave presente vazia |
| 32 | 4 | Tamanho do valor, 0 é permitido |
| 36 | 4 | CRC32C dos bytes 0 a 35 |
| 40 | variável | Chave se presente, em seguida valor |
| tamanho total − 4 | 4 | CRC32C de todos os bytes anteriores do registro |

O tamanho total é `44 + max(0, tamanho da chave) + tamanho do valor`. Validação usa aritmética com 64 bits antes da alocação do registro. Flags desconhecidas e versões diferentes não são interpretadas. CRC32C detecta alterações acidentais, não autentica conteúdo.

## Índice

Sem cabeçalho. Cada entrada ocupa 16 bytes: offset absoluto de 64 bits seguido da posição física de 64 bits no arquivo `.log`, ambos big-endian. Contém o primeiro registro do segmento e depois um registro a cada `indexInterval`. O log é a fonte de verdade. A reabertura compara as entradas com as calculadas durante a varredura e substitui índices ausentes ou diferentes; não é necessário sincronizar o índice para recuperar os registros.
