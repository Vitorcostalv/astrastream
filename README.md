# AstraStream

Plataforma de streaming de eventos escrita do zero em Java. A **Fase 1** entrega o motor local de armazenamento em disco. Não depende de Kafka, banco de dados, serviço externo ou framework no núcleo.

## Fase 1: Storage Engine

- Log binário append-only com offsets a partir de zero e rotação por tamanho.
- Busca por offset e leitura sequencial entre segmentos; índice esparso reconstruível.
- CRC32C para cabeçalho e registro; recuperação de escrita parcial no fim do segmento ativo.
- Escritas serializadas, leituras simultâneas, trava do diretório e sincronização configurável.

## Executar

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

É **um único log local**, sem broker de rede, replicação, grupos de consumidores, retenção ou compactação. O uso de rede, a coordenação entre servidores e a interface gráfica ficam para outras fases. Não há meta de desempenho validada; a abertura verifica todos os registros e lotes de registros grandes podem consumir bastante memória. Use lotes pequenos nesses casos.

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
