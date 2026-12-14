# Tópicos e partições

```text
data/
  .broker.lock
  topics/
    payments/
      topic.meta
      partitions/
        00000000/
        00000001/
```

A trava do broker torna o diretório exclusivo durante seu uso. As partições são independentes e seus offsets começam em zero. Neste broker há no máximo 64 partições por tópico e 128 abertas no total. A quantidade é imutável. Nomes de 1 a 249 caracteres ASCII aceitam letras, dígitos, `.`, `-` e `_`; reserva-se o prefixo `.staging-`, nomes de dispositivos Windows e ponto final. O nome exibido preserva a caixa, mas a consulta e exclusividade ignoram diferenças de maiúsculas/minúsculas para consistência entre plataformas.

Sem partição explícita e com chave (inclusive chave vazia), a seleção é `Math.floorMod(Arrays.hashCode(key), partitionCount)`. Sem chave, round-robin por tópico começa em zero e reinicia quando o broker abre. Partições não definem uma ordem total entre si. Timestamp Unix em milissegundos vem do servidor, não do relógio do cliente. Posicionamento e continuidade usam offsets.

## Metadados e recuperação

`topic.meta`: big-endian: magic 4 bytes `0x4153544D`, versão 2 bytes (=1), tamanho de nome 2 bytes, partições 4 bytes, timestamp 8 bytes, nome ASCII e CRC32C 4 bytes sobre todos os bytes anteriores.

A criação prepara partições em pasta de staging irmã, fecha os arquivos, grava metadados via temporário e força seus bytes. Só depois publica a pasta inteira com rename atômico; se o filesystem não suportar essa operação, não publica. A etapa final reabre os engines. Diretórios de staging deixados por uma interrupção não aparecem no catálogo e não são removidos automaticamente no boot. Uma pasta já publicada nunca é apagada em resposta a um erro.

Na abertura, cada tópico publicado precisa ter metadados válidos que correspondam à pasta, todas as pastas de partição e seu segmento inicial. Metadados inválidos e partição ausente falham a abertura em vez de recriar dados silenciosamente. Regras de truncamento do último registro, CRC, offset e sincronização seguem [a Fase 1](RECOVERY.md). Uma confirmação demonstra que a chamada `append` foi sincronizada no modelo da Fase 1; não implica que a entrada do diretório pai sobrevive a perda de energia. Preserve cópia do diretório antes de investigar falha ou corrupção.
