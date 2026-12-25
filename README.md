# AstraStream

Plataforma experimental de streaming de eventos escrita do zero em **Java 21**. Implementa armazenamento em disco, protocolo TCP e replicação distribuída por partição usando Raft, sem depender de Kafka ou de banco de dados externo.

## Visão geral

| Módulo | Papel |
| --- | --- |
| `storage-engine` | Log persistente segmentado, índices e recuperação de escrita parcial. |
| `broker` | Servidor TCP, tópicos e partições, com Netty. |
| `cluster` | Três nós estáticos, eleição e replicação por partição. |

```text
Cliente TCP -> broker/cluster -> log Raft por partição -> quorum -> Storage Engine
                  |
                  +-> standalone: Storage Engine local
```

**Estado:** a branch `main` entrega as fases 1 a 3. O [relatório da Fase 3](docs/PHASE_3_REPORT.md) documenta 90 testes aprovados na entrega original. O endurecimento sob carga ainda está em avaliação no [PR #3](https://github.com/Vitorcostalv/astrastream/pull/3); o Linux completou a carga de 10 mil eventos, mas a bateria Windows não atingiu o critério de estabilidade. Consulte o [diagnóstico da branch de hardening](https://github.com/Vitorcostalv/astrastream/blob/fix/phase-3-hardening/docs/PHASE_3_2_WINDOWS_STABILITY.md). Não confunda essa validação experimental com garantia de disponibilidade em produção.

## Fase 1: Storage Engine

- Log binário append-only com offsets a partir de zero e rotação por tamanho.
- Busca por offset e leitura sequencial entre segmentos; índice esparso reconstruível.
- CRC32C para cabeçalho e registro; recuperação de escrita parcial no fim do segmento ativo.
- Escritas serializadas, leituras simultâneas, trava do diretório e sincronização configurável.

## Executar o motor local

Requer **JDK 21**. O Maven Wrapper baixa a versão fixada do Maven na primeira execução. Sem conta ou serviço pago.

```sh
./mvnw clean verify
java -jar storage-engine/target/storage-engine-0.1.0-SNAPSHOT.jar data append "primeiro evento"
java -jar storage-engine/target/storage-engine-0.1.0-SNAPSHOT.jar data read 0
java -jar storage-engine/target/storage-engine-0.1.0-SNAPSHOT.jar data scan 0 10
```

No PowerShell, use `./mvnw.cmd clean verify`. A CLI imprime o conteúdo em hexadecimal para representar também bytes arbitrários. Use um diretório novo se quiser repetir o exemplo começando no offset zero.

## Usar em Java

```java
import io.astrastream.storage.api.StorageEngine;
import io.astrastream.storage.config.StorageConfig;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;

try (var store = StorageEngine.open(StorageConfig.defaults(Path.of("data")))) {
    long offset = store.append(null, "primeiro evento".getBytes(StandardCharsets.UTF_8));
    var record = store.read(offset).orElseThrow();
    System.out.println(new String(record.value(), StandardCharsets.UTF_8));
    var batch = store.readFrom(offset, 100);
}
```

`StorageConfig` permite configurar diretório, bytes por segmento, bytes por registro (já contando os 44 bytes de estrutura), intervalo de índice em número de registros, política de sincronização e criação automática. Padrão: 64 MiB por segmento, 4 MiB por registro, índice a cada 128 registros e `ALWAYS`. As opções e o comportamento após falha estão em [Recuperação](docs/RECOVERY.md).

## Verificação e limites

`clean verify` executa os testes e gera relatórios em `storage-engine/target/surefire-reports/` e `storage-engine/target/site/jacoco/`. A CI executa a mesma verificação no Linux e no Windows. O teste de encerramento abrupto usa outro processo Java e confere os registros que ele confirmou. Não simula corte de energia.

O módulo `storage-engine` é **um único log local**; o broker e a replicação pertencem aos módulos das fases 2 e 3. Não há grupos de consumidores, retenção ou compactação. Não há meta de desempenho validada; a abertura verifica todos os registros e lotes de registros grandes podem consumir bastante memória. Use lotes pequenos nesses casos.

- [Arquitetura](docs/ARCHITECTURE.md)
- [Formato binário](docs/STORAGE_FORMAT.md)
- [Recuperação e sincronização](docs/RECOVERY.md)
- [Decisões e limites](docs/DECISIONS.md)

[Relatório técnico da Fase 1](docs/PHASE_1_REPORT.md)

## Fase 2: broker TCP local

No primeiro terminal, compile e inicie o servidor:

```sh
./mvnw clean verify
java -jar broker/target/broker-0.1.0-SNAPSHOT.jar server --data ./data/broker --port 9092
```

No segundo terminal:

```sh
java -jar broker/target/broker-0.1.0-SNAPSHOT.jar ping
java -jar broker/target/broker-0.1.0-SNAPSHOT.jar topic create payments 3
java -jar broker/target/broker-0.1.0-SNAPSHOT.jar topic list
java -jar broker/target/broker-0.1.0-SNAPSHOT.jar produce payments "Pagamento aprovado"
java -jar broker/target/broker-0.1.0-SNAPSHOT.jar consume payments 0 0 100
```

Em um tópico novo, o primeiro registro sem chave vai para a partição 0. Em rodadas posteriores, use a partição indicada na confirmação. O consumo retorna `next`, o offset para a próxima leitura. Após parar com **Ctrl+C** e reiniciar com o mesmo diretório, os tópicos e registros confirmados continuam disponíveis. **Não exponha a porta 9092 em rede pública**: a Fase 2 ainda não tem TLS nem autenticação.

- [Arquitetura do broker](docs/BROKER_ARCHITECTURE.md)
- [Protocolo binário TCP](docs/NETWORK_PROTOCOL.md)
- [Tópicos, partições e recuperação](docs/TOPICS_AND_PARTITIONS.md)
- [Relatório técnico da Fase 2](docs/PHASE_2_REPORT.md)

## Fase 3: cluster Raft

Três nós independentes, com eleição e replicação por partição. O broker standalone da Fase 2 continua funcionando. Para o cluster, use o [guia de Compose e membership](docs/CLUSTER_MEMBERSHIP.md), veja as [garantias e limites](docs/CONSISTENCY_GUARANTEES.md) e consulte o [relatório técnico](docs/PHASE_3_REPORT.md).

### Manutenção e próximos passos

- Execute `./mvnw clean verify` (Windows: `./mvnw.cmd clean verify`) depois de atualizar o Java ou alterar código. Consulte os relatórios Surefire de cada módulo e os logs de CI.
- Para experimentar replicação, siga o guia de Compose acima em ambiente isolado com três volumes separados e uma chave exclusiva. Pare com `docker compose down`; não use `down -v` em volumes que queira manter.
- Antes de migrar dados, pare os processos e preserve uma cópia dos diretórios de cada membro, do mapa estático e da chave do cluster em local seguro. Não reutilize volumes entre nós ou altere a configuração de tópicos existente. Não há ferramenta de backup/restauração online validada.
- Limites: sem TLS ou autenticação de clientes, sem garantia exactly-once, sem snapshots/compactação ou membership dinâmico. Não publique portas na Internet. As verificações simulam falhas de processo e rede, não falta de energia física.
- Para investigar a próxima fase, use os testes de regressão e resultados do PR #3 como ponto de partida; não declare a fase concluída sem obter a bateria completa no Windows.
