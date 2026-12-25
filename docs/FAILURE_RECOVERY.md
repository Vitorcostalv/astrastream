# Recuperação de falhas

Ao abrir, cada grupo valida a identidade anterior, estado persistente e log, recupera um eventual último registro incompleto se ele não estava confirmado, e reaplica somente até o commit salvo. O nó volta como follower. Se recebeu um comando mas não recebeu novo commit do líder, esse comando não entra na projeção.

Para recuperar uma queda entre o force da projeção e o avanço de lastApplied, o motor percorre novamente o prefixo comprometido. Cada evento tem offset esperado igual ao número de eventos anteriores no grupo, sem contar no-ops. Se o Storage Engine já tem esse offset, os bytes de chave, timestamp e valor precisam coincidir; a operação vira verificação, não outro append. Se não existe, o evento é gravado no offset esperado. Uma sobra fora do prefixo confirmado ou um payload divergente gera falha na abertura.

Um nó sem quorum não confirma operações. Quando volta, recebe o prefixo legítimo do líder, e conflitos são removidos apenas do log Raft não confirmado. Se o líder caiu depois do quorum, mas antes da resposta, o cliente observa resultado **desconhecido**, não um rollback. Aplique a regra de negócio adequada antes de repetir uma escrita; não há deduplicação por correlation ID.

O relatório diferencia testes de processos, partição/demora/perda/repetição de RPC em sockets e smoke de containers. Os testes de desconexão têm seed e critérios observáveis; não são testes de corte de energia, falha de mídia, manipulação de pacote IP ou de armazenamento remoto.

## Phase 3.1 verification

The recovery matrix forcibly terminates child JVMs at named durability boundaries, including after the projected record is forced but before the in-memory applied index advances. These are process crashes, not power-loss certification. See the [hardening report](PHASE_3_HARDENING_REPORT.md).
