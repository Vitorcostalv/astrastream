# Recuperação e sincronização

Durante a abertura, o motor trava o diretório, ordena segmentos, verifica bases, offsets, tamanhos e CRCs, e calcula o próximo offset. Confira o caminho e a configuração antes de reabrir: reduzir o máximo de registro abaixo do tamanho de registros existentes faz a abertura falhar. Depois da verificação recupera índices auxiliares ausentes ou divergentes.

- **Escrita interrompida:** um prefixo plausível sem bytes suficientes para completar o último registro no **segmento ativo** é truncado até o fim do último registro íntegro. O truncamento é sincronizado. Quando o cabeçalho inteiro existe, seu CRC precisa conferir antes de aceitar a hipótese de payload parcial.
- **Corrupção:** magic, versão, flags, tamanho, offset ou CRC inconsistentes geram exceção. Um registro curto em segmento selado, um segmento intermediário ausente ou um CRC inválido em registro completo não são tratados como escrita interrompida. Não há descarte automático de registros íntegros para satisfazer uma abertura. Preserve uma cópia do diretório se precisar investigar.
- **Falha de I/O durante escrita ou force:** a instância não aceita novas operações. Feche e reabra para redescobrir o estado efetivo no disco. Uma falha ou término do processo antes da confirmação não garante que o registro ficou ausente. Se todos os bytes de um registro já estão no disco e passam as verificações, a reabertura pode encontrá-lo.

| Política | Quando ocorre a sincronização do log |
| --- | --- |
| `ALWAYS` | `FileChannel.force(true)` antes de retornar o offset de cada append |
| `MANUAL` | Com `force()`, no fechamento bem-sucedido e ao selar um segmento; antes disso, a escrita foi aceita pelo SO, mas não há promessa de sincronização |

O fechamento sempre tenta liberar os recursos, mesmo se houver erro de sincronização. O índice é reconstruível. A fase não sincroniza explicitamente entradas do diretório pai e não promete resistência a corte de energia, cache de hardware defeituoso, perda do disco ou semântica de sistemas de arquivos remotos.
