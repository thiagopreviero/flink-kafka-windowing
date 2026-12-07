# Janelas de tempo de evento com Flink e Kafka

Laboratório com Apache Kafka 3.9.1 em modo KRaft, Flink 1.20.5 (JobManager e TaskManager), conector Kafka 3.4.0-1.20, Java 17 e Kafka UI 0.7.2. O Docker compila o job com Maven dentro da imagem. Você precisa do Docker em execução com Compose v2 e acesso aos registros de imagens e ao Maven Central.

O job lê `window-events` e grava resultados JSON em `window-results`. Cada linha de entrada segue `tipo,chave,timestamp_ms,valor`, com timestamp Unix em milissegundos e chave alfanumérica com hífen ou sublinhado.

| Janela | Tipo de evento | Agregação | Configuração |
| --- | --- | --- | --- |
| Tumbling | `sensor` | Temperatura média por sensor | 5 minutos, sem sobreposição |
| Sliding | `transaction` | Média do valor por usuário | 10 minutos, com avanço de 1 minuto |
| Session | `activity` | Contagem de eventos por usuário | Intervalo de inatividade de 15 minutos |

Os watermarks toleram até 10 segundos fora de ordem para sensores e atividades e 30 segundos para transações. A janela fecha quando seu fim é alcançado pelo watermark. Os dados incluem uma mensagem com a chave reservada `_watermark` por tipo para avançar o relógio de cada fluxo. Essas mensagens são descartadas antes da agregação. A janela de sessão termina 15 minutos depois do último evento da sessão.

## Executar

Na raiz deste projeto, execute:

```sh
docker compose config -q
docker compose build jobmanager
docker compose up -d
docker compose wait kafka-init
docker compose ps
```

O inicializador cria os dois tópicos e termina com código zero. No painel do Flink, confira que há um TaskManager registrado e envie o job:

```sh
docker compose exec jobmanager flink run -d -m jobmanager:8081 \
  -c lab.WindowingJob /opt/flink/usrlib/windowing.jar
```

Quando o job aparecer como `RUNNING`, você pode fazer o teste manual pela Kafka UI, descrito abaixo. Para rodar a demonstração dos três tipos de janela, publique o arquivo de amostra uma vez:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --topic window-events < examples/events.csv
```

- [Painel do Flink](http://localhost:8081) para acompanhar o job e os operadores.
- [Kafka UI](http://localhost:8080) para consultar as mensagens de `window-events` e `window-results`.
- Clientes Kafka no computador usam `localhost:9092`. Os contêineres usam `kafka:29092`.

Se uma porta estiver ocupada, defina `FLINK_PORT`, `KAFKA_UI_PORT` ou `KAFKA_PORT` no arquivo `.env` do projeto antes de iniciar.

## Testar uma janela Tumbling pela Kafka UI

O teste envia duas leituras de temperatura e confere a média de uma janela de cinco minutos. Comece com o job em **RUNNING** no painel do Flink. Se o job já estiver rodando, use essa instância para evitar processar os mesmos eventos duas vezes.

1. Abra a [Kafka UI](http://localhost:8080) e vá em **Topics → window-events → Messages → Produce Message**.
2. Deixe **Key** em branco. Cole a primeira leitura em **Value** e clique em **Produce**. Se você já publicou essa leitura, siga para a próxima.

   ```text
   sensor,sensor-1,1796659200000,75.5
   ```

3. Abra **Produce Message** novamente e publique a segunda leitura em **Value**, com **Key** em branco.

   ```text
   sensor,sensor-1,1796659260000,78.0
   ```

4. Publique o marcador abaixo como mais uma mensagem, também em **Value**, com **Key** em branco. Ele avança o watermark para além do fim da janela. O Flink exclui o marcador da média.

   ```text
   sensor,_watermark,1796659520000,0
   ```

5. Abra **Topics → window-results → Messages**, clique em **Submit** e expanda o resultado com o botão **+** à esquerda da linha.

Com essas duas leituras na janela, o resultado esperado é:

```json
{
  "window": "tumbling",
  "key": "sensor-1",
  "start": "2026-12-07T16:00:00Z",
  "end": "2026-12-07T16:05:00Z",
  "count": 2,
  "average": 76.75
}
```

O Flink usa os timestamps no conteúdo das mensagens para definir a janela. Os campos `start` e `end` estão em UTC. Para repetir o teste no mesmo job, use timestamps de uma nova janela posterior ao último marcador. Por exemplo, some cinco minutos (300000 ms) aos três timestamps a cada rodada.

## Conferir a saída

Com os tópicos vazios e uma publicação da amostra, espere 15 mensagens ao todo. Os horários abaixo são de 1º de janeiro de 2024, em UTC. A ordem entre as janelas pode variar.

| Janela | Intervalo `[start, end)` | Resultado esperado |
| --- | --- | --- |
| Tumbling | 00:00–00:05 | 2 leituras, média 22 |
| Tumbling | 00:05–00:10 | 1 leitura, média 30 |
| Sliding | 00:00–00:10 e 00:01–00:11, entre outras | 2 transações e média 20 em cada um desses intervalos, 11 janelas deslizantes ao todo |
| Session | 00:01–00:19 | 2 atividades |
| Session | 00:20–00:35 | 1 atividade |

Você também pode ler as 15 mensagens pelo terminal:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic window-results --from-beginning \
  --max-messages 15 --timeout-ms 15000
```

`docker compose down` para os serviços e preserva as mensagens. O job começa no primeiro offset disponível a cada nova submissão, o que pode duplicar resultados de execuções anteriores. Para repetir a demo com tópicos vazios, `docker compose down -v` apaga os dados Kafka deste projeto.

## Referências

- [Artigo da Conduktor sobre windowing e Kafka](https://www.conduktor.io/glossary/windowing-in-apache-flink-tumbling-sliding-and-session-windows#integration-with-apache-kafka)
- [Conectores e versões compatíveis do Apache Flink](https://flink.apache.org/downloads/)
- [Conector Kafka 3.4.0-1.20 no Maven Central](https://central.sonatype.com/artifact/org.apache.flink/flink-connector-kafka/3.4.0-1.20)
- [Execução do Flink em Docker](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/resource-providers/standalone/docker/)
