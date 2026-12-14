# Relatório técnico: Fase 1

## Entrega

O `pom.xml` da raiz agrega o módulo `storage-engine`. A API e a CLI estão em `storage-engine/src/main/java/io/astrastream/storage/api`; persistência, segmentação, codificação, índice, configuração e recuperação estão em pacotes próprios. Os testes ficam em `storage-engine/src/test`, a CI em `.github/workflows/ci.yml` e os documentos de contrato em `docs/`.

O motor não usa bibliotecas externas em execução. Os dados vão para arquivos binários append-only, com offsets sequenciais, rotação de segmento sem dividir registros, dois CRCs e busca por índice esparso. Decisões e restrições: [arquitetura](ARCHITECTURE.md), [layout binário](STORAGE_FORMAT.md), [recuperação](RECOVERY.md) e [decisões](DECISIONS.md).

## Verificação local em Java 21, Linux

| Conjunto | Resultado |
| --- | --- |
| Integração e limites da API | 7 testes aprovados |
| Recuperação, truncamento e detecção de corrupção | 18 testes aprovados |
| Processos e concorrência | 2 testes aprovados |
| Total | 27 aprovados, 0 falhas, 0 ignorados |

O teste multiprocesso observou 12 confirmações do produtor, verificou que o segundo processo não abriu o mesmo diretório, encerrou o produtor à força, reabriu o armazenamento e comparou os bytes dos 12 eventos. O teste concorrente escreveu 3.000 registros com seis escritores e três leitores, sem duplicar offsets, e verificou todos os valores após reabrir. São verificações funcionais, não benchmarks.

JaCoCo na execução local: **294/323 linhas (91,02%)** e **147/183 ramos (80,33%)**. Relatórios reproduzíveis com `./mvnw clean verify` e acessíveis em `storage-engine/target/site/jacoco/`. A CLI empacotada também foi executada em processos separados: append retornou offsets 0 e 1, read retornou os bytes do segundo registro, e scan retornou ambos em ordem.

## Ajustes e limites

O motor distingue um cabeçalho corrompido de um registro encurtado; validar comprimentos sem proteger o cabeçalho permitiria confundir esses casos. Após erro de escrita, exige reabertura ao invés de continuar usando metadados potencialmente desatualizados. O índice persistido é comparado com o log e reconstruído quando diverge, inclusive quando o tamanho do arquivo parece correto.

A abertura faz varredura integral; a fase não implementa retenção, compactação, garantia de corte de energia nem proteção contra falhas de mídia. Antes de avançar, conferir as duas execuções da matriz no [GitHub Actions](https://github.com/Vitorcostalv/astrastream/actions) e tratar qualquer divergência de sistema de arquivos. Não há mudanças da Fase 2 nesta entrega.
