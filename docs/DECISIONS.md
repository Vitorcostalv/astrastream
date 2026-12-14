# Decisões da Fase 1

1. **Offsets densos em um log local.** Usar o par offset-base/posição física para separar o contrato público dos bytes no arquivo. Não antecipar tópicos, particionamento de rede ou eleição de líder.
2. **Log autoritativo; índice descartável.** A entrada persistida é um atalho. Validar e reconstruí-la a partir do log evita confiar em um índice deixado pela metade.
3. **Verificar o cabeçalho antes de interpretar truncamento.** Um CRC dedicado impede que mudança acidental no comprimento de um registro completo faça a recuperação descartá-lo silenciosamente.
4. **Escolher clareza e integridade primeiro.** Um escritor por vez, I/O posicional, scanner integral na abertura. Não há fsync em lote, leitura zero-copy, cache de canais de leitura ou benchmark comparativo nesta fase.
5. **Não confundir falha de processo com falha física.** O teste confirma recuperação de alterações reconhecidas após término forçado do processo produtor. Não mede perda de energia, throughput ou latência de produção.
6. **Assumir diretório dedicado e filesystem local.** A trava é cooperativa. Sem criptografia, autenticação, compactação, retenção, backup ou recuperação contra perda de mídia nesta fase.
