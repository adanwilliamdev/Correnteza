# Mini-broker

Broker de mensagens inspirado no Kafka, escrito do zero em **Java 21**, sem dependências em produção.
Feito para estudar o que existe por baixo de um broker: log append-only, recuperação de falhas,
protocolo binário sobre TCP, concorrência com virtual threads e consumer groups.

> Projeto de estudo. É um único nó, **sem replicação, autenticação ou TLS**. Não exponha em rede pública.

## Recursos

- Tópicos com partições; a mesma chave vai sempre para a mesma partição
- Log segmentado com CRC32 por registro e índice esparso
- Recuperação após queda: registros incompletos ou corrompidos no fim do segmento são truncados
- `acks=1` responde só depois do fsync; `acks=0` responde sem esperar o disco
- Retenção por idade e por tamanho
- Consumer groups com rebalanceamento, heartbeat e bloqueio de commits de membros desatualizados
- Long polling no consumo
- Backpressure por número de conexões e por bytes em voo
- `/health` e `/metrics` (formato Prometheus), incluindo lag por grupo

## Como rodar

```bash
mvn verify
java -jar target/mini-broker.jar server
```

Ou com Docker: `docker compose up --build`

Em outro terminal:

```bash
alias mb='java -jar target/mini-broker.jar'
mb create-topic pedidos 3
mb consume pedidos faturamento            # deixe rodando (abra dois para ver o rebalanceamento)
echo "pedido criado" | mb produce pedidos --key cliente-42
curl localhost:9093/metrics
```

## Usando em Java

```java
try (var client = new MiniClient("localhost", 9092)) {
    client.createTopic("pedidos", 3);
    client.send("pedidos", "cliente-42", "pedido criado");

    try (var consumer = new GroupConsumer(client, "faturamento", "pedidos")) {
        consumer.poll(1000, (partition, record) -> System.out.println(new String(record.value())));
    }
}
```

## Arquitetura

```
cliente ──TCP──> BrokerServer ──> RequestHandler ──┬─> TopicStore ─> PartitionLog ─> Segment
                 (conexões,        (comandos)      ├─> OffsetStore
                  backpressure)                    └─> GroupCoordinator
```

| Pacote     | Responsabilidade |
|------------|------------------|
| `storage`  | Registros, segmentos, tópicos e offsets em disco |
| `broker`   | Servidor, execução dos comandos, configuração e métricas |
| `consumer` | Membros dos grupos e atribuição de partições |
| `protocol` | Frames, códigos de comando e erro, leitura segura de payloads |
| `client`   | Cliente TCP e consumidor em grupo |
| `cli`      | Linha de comando |

Dados em disco:

```
data/
  topics/<topico>/p<N>/00000000000000000000.log
  offsets/<grupo>.offsets
```

## Configuração

| Variável | Padrão |
|---|---|
| `MB_HOST` | `127.0.0.1` |
| `MB_PORT` / `MB_METRICS_PORT` | `9092` / `9093` (`-1` desliga as métricas) |
| `MB_DATA_DIR` | `data` |
| `MB_MAX_CONNECTIONS` | `1024` |
| `MB_MAX_REQUEST_BYTES` | 8 MiB |
| `MB_MAX_IN_FLIGHT_BYTES` | 64 MiB |
| `MB_SEGMENT_BYTES` | 64 MiB |
| `MB_RETENTION_MS` / `MB_RETENTION_BYTES` | 24 h / 512 MiB por partição (`0` = sem limite) |
| `MB_SESSION_TIMEOUT_MS` | `10000` |

## Protocolo

Frame: `[tamanho:int32][código:byte][payload]`. Inteiros em big-endian; `string` e `bytes` são
`[tamanho:int32][dados]`, com `-1` para nulo. A resposta usa o código `0x00` (OK) ou
`0x7F` (erro: `codigo:int16, mensagem:string`).

| Código | Comando | Requisição | Resposta |
|---|---|---|---|
| `01` | PRODUCE | topico, particao:i32, acks:i32, n:i32, n × (chave, valor) | primeiro:i64, ultimo:i64 |
| `02` | FETCH | topico, particao:i32, offset:i64, maxBytes:i32, maxEsperaMs:i32 | fim:i64, n:i32, n × registro |
| `03` | COMMIT_OFFSET | grupo, topico, particao:i32, offset:i64, membro, geracao:i32 | vazio |
| `04` | FETCH_OFFSET | grupo, topico, particao:i32 | offset:i64 |
| `05` | CREATE_TOPIC | topico, particoes:i32 | vazio |
| `06` | LIST_TOPICS | vazio | n:i32, n × (topico, particoes:i32) |
| `07` | JOIN_GROUP | grupo, topico, membro | membro, geracao:i32, n:i32, n × i32 |
| `08` | HEARTBEAT | grupo, topico, membro | igual a JOIN_GROUP |
| `09` | LEAVE_GROUP | grupo, topico, membro | vazio |

Erros: `0` requisição inválida, `1` tópico desconhecido, `2` backpressure, `3` membro desconhecido,
`4` rebalanceamento necessário, `5` erro interno.

Registro: `[crc32:4][magic:1][flags:1][timestamp:8][offset:8][keyLen:4][key][valLen:4][val]`

## Decisões e limites

- **Entrega pelo menos uma vez.** O offset é confirmado depois do processamento, então pode haver
  repetição. Os consumidores devem ser idempotentes.
- **Lote não é transação.** O lote é validado antes de gravar, mas uma queda no meio da escrita
  pode deixar só o começo dele.
- **Índice em memória**, reconstruído na abertura: simples e sempre coerente com o log, ao custo de
  um início mais lento com muitos dados.
- **Um lock por partição** para leitura e escrita. O fsync de `acks=1` acontece dentro dele, sem
  agrupamento de commits.
- O fsync cobre o conteúdo dos arquivos, não a entrada de diretório de segmentos recém-criados.
- Os grupos ficam em memória: após reiniciar o broker, os consumidores entram de novo sozinhos.

## Próximos passos possíveis

Group commit, replicação líder/seguidor, produtor idempotente, compactação por chave e TLS.
