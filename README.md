<div align="center">

# 🌊 Correnteza

**Um broker de mensagens no estilo Kafka, escrito do zero em Java 21.**

Sem frameworks e sem dependências em produção.

![Java](https://img.shields.io/badge/Java-21-orange)
![CI](https://github.com/adanwilliamdev/correnteza/actions/workflows/ci.yml/badge.svg)

<img src="docs/painel.png" alt="Painel do Correnteza com vazão, partições e atraso dos consumer groups" width="760">

</div>

## Por que este projeto existe

Usar Kafka é uma coisa; entender o que acontece por dentro é outra. O Correnteza implementa as peças
principais de um broker: log em disco, recuperação após queda, protocolo binário sobre TCP,
concorrência, consumer groups e produtor idempotente.

## Recursos

| | |
|---|---|
| **Armazenamento** | Log segmentado, CRC32 por registro, índice esparso, retenção por idade e tamanho |
| **Durabilidade** | `acks=1` com fsync e *group commit*; recuperação que trunca escritas incompletas |
| **Produtor** | Idempotente: reenvia após falha de rede sem duplicar |
| **Consumo** | Consumer groups com rebalanceamento, heartbeat, *fencing* por geração e long polling |
| **Proteção** | Token de acesso, limite de conexões, orçamento de bytes em voo, validação de nomes e frames |
| **Operação** | Painel web ao vivo, métricas Prometheus, Docker e CI |

## Começando

Requisitos: JDK 21 e Maven 3.9+, ou apenas Docker.

```bash
mvn verify
java -jar target/correnteza.jar server
```

Abra o painel em **http://localhost:9093**.

Em outro terminal (Linux/macOS):

```bash
alias cr='java -jar target/correnteza.jar'
cr create-topic pedidos 3
echo "pedido criado" | cr produce pedidos --key cliente-42
cr consume pedidos faturamento
```

No Windows (PowerShell), troque o `alias` por:

```powershell
function cr { $input | java -jar target\correnteza.jar @args }
```

Com Docker: `docker compose up --build`

Para ver o rebalanceamento, rode `cr consume pedidos faturamento` em dois terminais.

## Usando em Java

```java
try (var admin = new Client("localhost", 9092)) {
    admin.createTopic("pedidos", 3);
}

try (var producer = new Producer("localhost", 9092)) {
    producer.send("pedidos", "cliente-42", "pedido criado");
}

try (var client = new Client("localhost", 9092);
     var consumer = new GroupConsumer(client, "faturamento", "pedidos")) {
    consumer.poll(1000, (partition, record) -> System.out.println(new String(record.value())));
}
```

## Arquitetura

```mermaid
flowchart LR
    P[Producer] -->|TCP| S[BrokerServer]
    C[GroupConsumer] -->|TCP| S
    S --> H[RequestHandler]
    H --> T[TopicStore]
    T --> L[PartitionLog]
    L --> G[Segment .log]
    H --> O[OffsetStore]
    H --> R[GroupCoordinator]
    S --> M[Painel e métricas :9093]
```

| Pacote | Responsabilidade |
|---|---|
| `storage` | Registros, segmentos, tópicos, offsets e estado dos produtores |
| `broker` | Servidor, comandos, configuração, painel e métricas |
| `consumer` | Membros dos grupos e atribuição de partições |
| `protocol` | Frames, códigos e leitura segura de payloads |
| `client` | `Client`, `Producer` e `GroupConsumer` |
| `cli` | Linha de comando |

## Como funciona

### Group commit

O `fsync` é a parte cara da escrita durável. Ele acontece **fora** do lock de escrita: enquanto uma
thread sincroniza o disco, as outras continuam gravando, e o próximo `fsync` cobre todas de uma vez.

Consumidores e seguidores só recebem o que já passou por fsync (inclusive o gravado com `acks=0`).
Se um fsync falhar, a partição recusa novas escritas até o broker reiniciar.

### Produtor idempotente

Se a conexão cai depois que o broker gravou, mas antes de a resposta chegar, um reenvio comum
duplicaria a mensagem. Cada registro carrega `producerId` e `sequence`; o broker reconhece o que já
tem e devolve o offset original. O estado é reconstruído do próprio log após reiniciar.

A garantia vale para as retentativas de uma mesma instância de `Producer`, por partição.

### Recuperação

Um registro inválido no último segmento faz o trecho final ser movido para um arquivo `.corrupt-*`
(apague-o manualmente depois de analisar). Em um segmento já fechado, o broker se recusa a iniciar.
Offsets confirmados além do fim do log são ajustados na inicialização.

### Consumer groups

Cada entrada ou saída de membro cria uma nova **geração** e redistribui as partições. Um consumidor
que ficou para trás não consegue confirmar offsets com a geração antiga. A entrega é
**pelo menos uma vez**, então o processamento deve ser idempotente.

O `GroupConsumer` envia heartbeats em uma thread própria (usa uma segunda conexão) e sai de cena se o
`poll` ficar 5 minutos sem avançar.

## Desempenho

Escrita durável (um registro de 100 bytes por chamada, direto no `PartitionLog`, sem rede), em uma
VM Linux de 2 vCPUs, antes e depois do group commit, duas rodadas:

| Produtores concorrentes | Antes | Com group commit |
|---|---|---|
| 32 | ~9.000 msg/s | 11.000 a 13.000 msg/s |

Com um único produtor a variação entre rodadas foi grande demais para comparar. Os números dependem
muito do disco. Meça no seu:

```bash
cr bench 100000 100 1 32    # mensagens, bytes, lote, produtores
```

## Configuração

| Variável | Padrão |
|---|---|
| `CORRENTEZA_HOST` | `127.0.0.1` |
| `CORRENTEZA_PORT` / `CORRENTEZA_METRICS_PORT` | `9092` / `9093` (`-1` desliga o HTTP) |
| `CORRENTEZA_TOKEN` | vazio (sem autenticação) |
| `CORRENTEZA_TLS_KEYSTORE` / `_PASSWORD` | vazio (sem TLS); arquivo PKCS12 do broker |
| `CORRENTEZA_COMPACTED_TOPICS` | vazio; nomes separados por vírgula |
| `CORRENTEZA_REPLICA_OF` | vazio; `host:porta` do líder |
| `CORRENTEZA_DATA_DIR` | `correnteza-data` |
| `CORRENTEZA_MAX_CONNECTIONS` | `1024` |
| `CORRENTEZA_MAX_REQUEST_BYTES` | 8 MiB |
| `CORRENTEZA_MAX_IN_FLIGHT_BYTES` | 64 MiB |
| `CORRENTEZA_SEGMENT_BYTES` | 64 MiB |
| `CORRENTEZA_SEGMENT_MS` | 1 h; idade para fechar o segmento ativo (`0` = só por tamanho) |
| `CORRENTEZA_RETENTION_MS` / `CORRENTEZA_RETENTION_BYTES` | 24 h / 512 MiB por partição (`0` = sem limite) |
| `CORRENTEZA_SESSION_TIMEOUT_MS` | `10000` |
| `CORRENTEZA_REQUEST_TIMEOUT_MS` | `30000` (receber um frame e enviar a resposta) |

Com token, o painel pede usuário e senha: o usuário é qualquer um e a senha é o token.

| HTTP (porta 9093) | |
|---|---|
| `/` | Painel |
| `/api/status` | Estado em JSON |
| `/metrics` | Formato Prometheus |
| `/health` | Verificação de saúde (sem token) |

## Protocolo

Frame: `[tamanho:int32][código:byte][payload]`, em big-endian. `string` e `bytes` são
`[tamanho:int32][dados]`, com `-1` para nulo. Respostas usam `00` (OK) ou `7F`
(erro: `codigo:int16, mensagem:string`).

| Código | Comando | Requisição | Resposta |
|---|---|---|---|
| `01` | PRODUCE | topico, particao:i32, acks:i32, producerId:i64, sequencia:i32, n:i32, n × (chave, valor) | primeiro:i64, ultimo:i64 |
| `02` | FETCH | topico, particao:i32, offset:i64, maxBytes:i32, maxEsperaMs:i32 | fim:i64, n:i32, n × registro |
| `03` | COMMIT_OFFSET | grupo, topico, particao:i32, offset:i64, membro, geracao:i32 | vazio |
| `04` | FETCH_OFFSET | grupo, topico, particao:i32 | offset:i64 |
| `05` | CREATE_TOPIC | topico, particoes:i32 | vazio |
| `06` | LIST_TOPICS | vazio | n:i32, n × (topico, particoes:i32) |
| `07` | JOIN_GROUP | grupo, topico, membro | membro, geracao:i32, n:i32, n × i32 |
| `08` | HEARTBEAT | grupo, topico, membro | igual a JOIN_GROUP |
| `09` | LEAVE_GROUP | grupo, topico, membro | vazio |
| `0A` | INIT_PRODUCER | vazio | producerId:i64 |
| `0B` | AUTH | token | vazio |
| `0C` | GROUP_OFFSETS | vazio | n:i32, n × (grupo, m:i32, m × (topico:particao, offset:i64)) |

Erros: `0` requisição inválida, `1` tópico desconhecido, `2` backpressure, `3` membro desconhecido,
`4` rebalanceamento necessário, `5` erro interno, `6` não autorizado, `7` sequência fora de ordem, `8` broker não é o líder.

Registro:
`[crc32:4][magic:1][flags:1][timestamp:8][offset:8][producerId:8][sequence:4][keyLen:4][key][valLen:4][val]`

## TLS

```bash
keytool -genkeypair -alias broker -keyalg EC -validity 365 -storetype PKCS12 \
  -keystore broker.p12 -storepass troque-esta-senha -ext SAN=dns:localhost,ip:127.0.0.1
keytool -exportcert -alias broker -keystore broker.p12 -storepass troque-esta-senha -rfc -file broker.crt
keytool -importcert -noprompt -alias broker -file broker.crt -storetype PKCS12 \
  -keystore trust.p12 -storepass troque-esta-senha
```

No broker, defina `CORRENTEZA_TLS_KEYSTORE=broker.p12` e `CORRENTEZA_TLS_KEYSTORE_PASSWORD`. Nos clientes,
`CORRENTEZA_TLS_TRUSTSTORE=trust.p12` e `CORRENTEZA_TLS_TRUSTSTORE_PASSWORD` (ou `CORRENTEZA_TLS=true` para um
certificado de autoridade pública). Vale para a porta do broker e para o painel (HTTPS).

## Compactação

Tópicos em `CORRENTEZA_COMPACTED_TOPICS` guardam o valor mais recente de cada chave e não sofrem retenção
por idade ou tamanho. Só segmentos fechados são compactados, a cada 30 s. Enviar `value` nulo apaga a chave
(o tombstone fica por 24 h). O mapa de chaves é montado em memória.

## Replicação

```bash
CORRENTEZA_REPLICA_OF=lider:9092 CORRENTEZA_DATA_DIR=copia java -jar target/correnteza.jar server
```

O seguidor copia tópicos, registros e offsets, e aceita apenas leituras. Use no seguidor o mesmo token e a
mesma lista de tópicos compactados do líder. A replicação é **assíncrona** e **não há failover automático**:
para promover o seguidor, pare o líder, reinicie o seguidor sem `CORRENTEZA_REPLICA_OF` e aponte os clientes
para ele. O antigo líder só pode voltar como seguidor com o diretório de dados vazio.

## Limites conhecidos

- **Sem failover automático nem confirmação pelo seguidor.** Uma falha do líder pode perder o que ainda não foi copiado.
- Um lote não é uma transação: uma queda pode deixar só o começo dele (o reenvio do `Producer` completa).
- Índice e estado dos produtores são reconstruídos lendo o log, então o início fica mais lento com muitos dados.
- O fsync cobre o conteúdo dos arquivos, não a entrada de diretório de segmentos recém-criados.
- Os membros dos grupos ficam em memória e entram de novo sozinhos após um reinício.

## Próximos passos

- [ ] Eleição de líder e `acks` que espere o seguidor

## Licença

[Apache 2.0](LICENSE)
