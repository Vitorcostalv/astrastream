# Membership fixo e execução

Três membros com IDs 1, 2 e 3; cada nó roda um processo, tem endpoint TCP interno e volume próprio. Todos recebem o mesmo mapa de peers, a mesma lista de tópicos/partições e uma chave de 32 bytes compartilhada. A lista é fixa e ordenada por nome, com IDs numéricos de grupo por partição, sem grupo compartilhado acidentalmente. Boot com identidade, tópicos ou chave diferentes no mesmo volume falha. Não reutilize o mesmo volume em outro nó.

O modo cluster usa tópicos estáticos configurados em `ASTRA_TOPICS` (até 16 grupos). `LIST_TOPICS` e `DESCRIBE_TOPIC` mostram essa configuração. `CREATE_TOPIC` dinâmico é só do modo standalone: em cluster, requer bootstrap da mesma configuração para todos; não altere a lista em volumes existentes. O timestamp de criação do catálogo estático é 0 (não há instante de CREATE replicado).

| Ambiente | Função |
| --- | --- |
| ASTRA_NODE | ID deste nó (1, 2 ou 3) |
| ASTRA_DATA | Diretório exclusivo para este nó |
| ASTRA_PEERS | Ex.: `1=node-1:9191,2=node-2:9191,3=node-3:9191` |
| ASTRA_TOPICS | Ex.: `events:2,payments:1` |
| ASTRA_HOST / ASTRA_PORT | Bind TCP público, padrão `127.0.0.1:9092` |
| ASTRA_PEER_BIND | Bind interno, padrão `127.0.0.1` |
| ASTRA_CLUSTER_KEY | 32 bytes hex, mesmo segredo em todos os membros |

## Compose

```sh
./mvnw clean verify
export ASTRA_CLUSTER_KEY=$(openssl rand -hex 32)
docker compose up -d --build
docker compose ps
java -jar cluster/target/cluster-0.1.0-SNAPSHOT.jar status 127.0.0.1 19092 events 0
```

Consulte também 19093 e 19094 para localizar o líder; o ID 1, 2 ou 3 corresponde às portas 19092, 19093 ou 19094. Para testar falha, `docker compose stop node-1` e `docker compose start node-1`. Use `docker compose down` para parar mantendo volumes. **Não use `down -v` em dados que deseja preservar.** Guarde o mesmo segredo entre reinicializações dos volumes. O smoke automatizado usa projeto e volumes descartáveis separados.

## Segurança

O TCP público é **sem TLS e sem autenticação de clientes**; Compose só publica em loopback. O plano peer fica na rede privada do Compose. Cada troca interna usa desafio aleatório por conexão mais HMAC-SHA256, vinculando identidade configurada de origem/destino, grupo e conteúdo. Não há criptografia de tráfego, certificados ou chaves individuais. Quem possui a chave do cluster é confiável e poderia representar um membro; o modelo Raft aqui assume peers não bizantinos. Isolamento de rede e uma chave exclusiva são requisitos operacionais; não exponha portas internas nem públicas na Internet.
