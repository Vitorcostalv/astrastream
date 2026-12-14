# Protocolo TCP AstraStream v1

Todos os inteiros em big-endian. Cliente oficial tem uma requisição em trânsito por conexão e não tenta reenviar PRODUCE. O broker aceita frames fragmentados ou agrupados e preserva a ordem por conexão dentro dos limites configurados.

| Campo | Tamanho | Valor |
| --- | ---: | --- |
| Frame length | i32 | Bytes após o próprio prefixo; mínimo 20, máximo padrão 8 MiB |
| Magic | i32 | `0x41535442` (ASTB) |
| Version | u8 | 1 |
| Operation | u8 | Ver tabela; resposta é opcode OR `0x80` |
| Flags | u16 | 0 |
| Correlation ID | i64 | Preservado na resposta; não oferece deduplicação |
| Payload | variável | Definido por operação |
| CRC32C | u32 | De Magic até o fim do payload, sem prefixo nem CRC |

`str`: comprimento u16 seguido por UTF-8 estrito, sem terminador. `topicInfo`: nome str, partições i32, criação i64 (Unix ms). `blobs`: comprimento chave i32 (−1 nula, 0 vazia), comprimento valor i32 (0 vazio, não pode ser negativo), bytes da chave se presente e bytes do valor. `record`: offset i64, timestamp i64, blobs. Campos listados em ordem; qualquer byte extra em requisição é rejeitado.

Toda resposta começa com status u16. Se não for SUCCESS, o resto é uma única str de diagnóstico, sem stack trace ou caminho de arquivo.

| Opcode | Operação | Payload da requisição | Restante da resposta de sucesso |
| ---: | --- | --- | --- |
| 1 | PING | vazio | vazio |
| 2 | CREATE_TOPIC | nome str, quantidade i32 | topicInfo |
| 3 | LIST_TOPICS | vazio | quantidade i32, N topicInfo |
| 4 | DESCRIBE_TOPIC | nome str | topicInfo |
| 5 | PRODUCE | nome str, partição i32 (−1 = automática), blobs | nome str, partição i32, offset i64, timestamp i64 |
| 6 | FETCH | nome str, partição i32, offset i64, limite de registros i32, limite de bytes i32 | high watermark i64, próximo offset i64, quantidade i32, N record |

O high watermark é **exclusivo**: igual ao próximo offset a ser atribuído. Um FETCH em exatamente esse offset retorna vazio; um offset superior ou negativo gera erro. O limite de bytes cobre a soma dos records serializados (24 bytes fixos mais chave/valor por registro), não inclui a estrutura do frame e os campos do lote. Se o primeiro registro não cabe, retorna FETCH_LIMIT_TOO_SMALL; se algum registro posterior não cabe, retorna a parte que cabe e o offset em que parou. A leitura não remove nada.

| Status | Código | Significado |
| --- | ---: | --- |
| SUCCESS | 0 | Operação completou |
| INVALID_REQUEST | 1 | Campos, flags ou limites inválidos |
| UNSUPPORTED_VERSION | 2 | Versão incompatível |
| UNKNOWN_OPERATION | 3 | Opcode não implementado |
| TOPIC_NOT_FOUND | 4 | Tópico não existe |
| TOPIC_ALREADY_EXISTS | 5 | Tópico já existe |
| INVALID_TOPIC | 6 | Nome inválido |
| INVALID_PARTITION | 7 | Número de partição inválido |
| OFFSET_OUT_OF_RANGE | 8 | Offset fora do log |
| RECORD_TOO_LARGE | 9 | Registro acima do limite |
| FETCH_LIMIT_TOO_SMALL | 10 | Primeiro registro excede o orçamento |
| CORRUPT_FRAME | 11 | Magic/CRC incorreto; socket fechado depois da resposta, se possível |
| BROKER_UNAVAILABLE | 12 | Broker não aceita a operação |
| OVERLOADED | 13 | Fila ou capacidade de partições cheia |
| INTERNAL_ERROR | 14 | Falha interna sem detalhes sensíveis |

Comprimentos fora do intervalo e conexão incompleta que excede o prazo são encerrados sem resposta. Na rejeição por fila cheia e em frames corrompidos, opcode e ID do erro são recuperados do cabeçalho apenas quando há bytes suficientes; em um frame corrompido esse ID não é confiável. CRC32C detecta erros acidentais, não autentica ninguém.
