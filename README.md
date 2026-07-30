# teste-tecnico-cadmus

Núcleo ilustrativo de um serviço que ingere eventos de iniciação de
pagamento (CRIADA → AUTORIZADA → LIQUIDADA/REJEITADA), garante ordem por
transação e processamento sem duplicidade, e propaga para consumidores
internos via Kafka. Escopo deliberadamente enxuto: o objetivo é expor o
raciocínio sobre ordenação, idempotência e o incidente de produção — não
entregar um serviço completo (ver [o que ficou de fora](#o-que-ficou-de-fora-e-por-quê)).

## Estrutura

```
internal/payment       máquina de estados pura: Decide(snapshot, evento) -> Decision
internal/idempotency   barreira de dedup por EventID (MarkIfAbsent)
internal/processing    costura idempotency + StateStore + payment.Decide -> Ack (Commit/DLQ/Retry)
internal/security      slog.Handler que redige campos sensíveis (LGPD)
deploy/                docker-compose com Kafka (KRaft) + Postgres
docs/adr/              decisões de arquitetura
```

Só stdlib do Go no núcleo — os testes rodam offline, sem broker nem banco.

## Rodando

```bash
go vet ./...
go test ./...          # -race requer cgo (gcc); ver nota abaixo
go test -race ./...
```

> Nota: neste ambiente de desenvolvimento local não havia `gcc` instalado
> (cgo é pré-requisito do `-race`), então a suíte foi validada aqui com
> `go test ./...` (saída abaixo). O workflow em `.github/workflows/ci.yml`
> roda `go vet` + `go test -race` no runner `ubuntu-latest`, que já vem com
> gcc — é lá que a suíte completa com detecção de data race é validada em
> todo push/PR.

Saída de `go vet ./... && go test ./...`:

```
ok  	teste-tecnico-cadmus/internal/idempotency	0.003s
ok  	teste-tecnico-cadmus/internal/payment	0.003s
ok  	teste-tecnico-cadmus/internal/processing	0.004s
ok  	teste-tecnico-cadmus/internal/security	0.002s
```

## Análise do incidente

**Sintomas, 03:10, pico 3x por campanha de parceiro:**
lag de consumo cresce continuamente · p99 de liquidação sobe de 200ms para
segundos · antifraude reporta eventos duplicados.

### Hipótese central: rebalance storm

Sob 3x de carga, o tempo para processar um lote (`poll()`) passa a
estourar `max.poll.interval.ms`. O broker interpreta o consumer como morto,
dispara um rebalance, e as partições são reatribuídas — inclusive as que
tinham offsets processados mas ainda **não commitados** (porque o commit só
acontece depois do processamento terminar, ADR 0002). O novo dono da
partição reprocessa esses eventos a partir do último offset commitado, ou
seja: **duplicatas**. E cada rebalance pausa o consumo do grupo inteiro
durante a reatribuição, o que **soma lag** em cima do lag que já estava
crescendo por causa do processamento lento. É um ciclo que se retroalimenta:
mais lag → lotes maiores esperando → mais tempo de processamento por poll →
mais chance de novo rebalance.

Isso explica os três sintomas com uma causa só, o que a torna a hipótese
mais econômica — mas "econômica" não é "confirmada". A tabela abaixo lista
como confirmar ou refutar essa e outras hipóteses plausíveis antes de tratar
qualquer uma como certa.

### Hipóteses (como confirmar / refutar)

| # | Hipótese | Como confirmar | Como refutar |
|---|----------|-----------------|---------------|
| 1 | **Rebalance storm**: processamento estoura `max.poll.interval.ms` sob 3x, causando rebalance → reentrega de offsets não commitados | Métrica `kafka_consumergroup_rebalance_count` (ou logs do broker `GroupCoordinator`) mostrando picos alinhados com o início do lag; tempo médio de processamento por poll batch se aproximando/excedendo `max.poll.interval.ms` configurado | Se não há eventos de rebalance no período (generation ID do consumer group estável nos logs), a hipótese cai — o lag/duplicata tem outra origem |
| 2 | **Dependência síncrona lenta** no caminho de liquidação (ex.: chamada a score de risco/antifraude bloqueando o processamento do evento) | Tracing/APM mostrando o p99 concentrado num span específico de chamada externa; correlação temporal entre latência dessa dependência e o salto do p99 de liquidação | Se a latência por evento processado permanece estável e só as métricas de fila/consumer se movem, a dependência não é o gargalo |
| 3 | **Produtor duplicando na origem** (retry sem idempotent producer, ou `acks` mal configurado) | Duplicatas no antifraude com **EventID idêntico** já visto anteriormente **antes** de qualquer rebalance registrado; `enable.idempotence=false` ou ausência dessa config no producer | Se as duplicatas só aparecem em janelas que coincidem com rebalances, e o producer já roda com idempotência habilitada, a origem não é o producer |
| 4 | **Sub-provisionamento do consumer** sob o pico 3x (HPA não escala a tempo, ou `maxReplicas` limita abaixo do necessário) | Timeline de réplicas do Deployment/HPA no Kubernetes batendo no teto de `maxReplicas` exatamente quando o lag começa a crescer; poucas réplicas processando muitas partições cada | Se o número de réplicas escalou com folga e permaneceu abaixo do teto, sub-provisionamento não é a causa direta (mas pode ser fator agravante de #1) |
| 5 | **CPU throttling no pod** (limits de Kubernetes mal dimensionados para o pico) atrasando o loop de poll/heartbeat a ponto de estourar `session.timeout.ms`/`max.poll.interval.ms` | `container_cpu_cfs_throttled_periods_total` subindo junto com o início do incidente; uso de CPU colado no `limits.cpu` configurado | Se CPU e memória dos pods ficam com folga confortável durante todo o pico, throttling não é a causa |
| 6 | **Problema do lado do broker/rede** (ISR encolhendo, broker sob carga, blip de rede na AZ) independente do comportamento do consumer | Métricas do broker (`UnderReplicatedPartitions`, latência de request) degradando no mesmo intervalo; eventos de rede/AZ no CloudWatch | Se as métricas do broker permanecem saudáveis o tempo todo e só o lado consumer mostra sintoma, a causa está no consumer, não no broker |

### Ordem de mitigação sob incerteza

Não dá para esperar a investigação completa às 03:10 com o sistema
degradando — mas também não se aplica tudo de uma vez, porque isso destrói
a chance de saber depois o que realmente resolveu. Ordem por
**menor risco / mais rápido de reverter primeiro**, validando cada passo
antes do próximo (detalhe completo em
[`docs/adr/0003-postura-mitigacao-incidente.md`](docs/adr/0003-postura-mitigacao-incidente.md)):

1. **Reduzir `max.poll.records`** — encolhe o lote por poll, reduzindo a
   chance de estourar `max.poll.interval.ms` mesmo com processamento lento.
   Config-only, reversível em minutos, não muda comportamento de negócio.
   Se isso já normaliza o lag, é evidência forte a favor da hipótese 1.
2. **Circuit breaker na dependência lenta** (se a hipótese 2 for
   confirmada) — evita que uma dependência degradada trave o consumer
   inteiro; falha rápido em vez de acumular lag.
3. **Rate-limit no parceiro da campanha** — último recurso: impacta volume
   de negócio diretamente, então só depois que 1 e 2 não resolveram.

Como a arquitetura já é *at-least-once com idempotência em duas camadas*
(ADR 0002), duplicatas durante o incidente não corrompem estado — geram
trabalho extra e ruído no antifraude, mas não inconsistência. Isso é o que
dá espaço para mitigar em etapas em vez de precisar de uma correção
perfeita de primeira.

## O que ficou de fora e por quê

Escopo cortado deliberadamente para manter o núcleo pequeno e o raciocínio
visível, não por esquecimento:

- **Wiring real de Kafka** (sarama/kgo/confluent-kafka-go) — o `Processor`
  é agnóstico ao transporte de propósito; conectar um client real é
  mecânico e vira ruído de import/config em cima da lógica que importa.
- **Implementação Postgres** de `idempotency.Barrier` e `processing.StateStore`
  — só o esboço comentado (`INSERT ... ON CONFLICT DO NOTHING`) está no
  código; implementar de verdade puxa driver, pool de conexões e migrations
  para um teste que quer avaliar a máquina de estados, não SQL.
- **Atomicidade entre dedup e persistência de estado** — o Processor marca
  o `EventID` como visto *antes* de salvar o snapshot; se o processo cair
  entre as duas operações, o evento pode ser perdido numa redelivery
  futura. Em produção isso se resolve fazendo as duas coisas na mesma
  transação Postgres. Documentado como limitação aceita em
  `internal/processing/processor.go` e no ADR 0002, não escondido.
- **DLQ real** — `Ack == AckDLQ` sinaliza a intenção; publicar de fato num
  tópico de dead-letter é responsabilidade do wiring do Kafka, fora do
  núcleo.
- **HTTP/REST da ingestão** — o enunciado pede o núcleo de domínio, não a
  camada de API; adicionar handlers HTTP não testaria nada novo sobre
  ordenação/dedup.
- **OIDC/validação de JWT completa** — só o esboço em comentário
  (`internal/security/redact.go`); é ortogonal ao problema de
  ordem/duplicidade que o teste quer ver resolvido.
- **Observabilidade (métricas Prometheus, tracing)** — mencionada na
  análise do incidente como o que *seria consultado* para confirmar cada
  hipótese, mas não instrumentada aqui.
- **Manifests Kubernetes** — só docker-compose para infraestrutura local
  (Kafka + Postgres); k8s/Helm é implantação, não o núcleo do exercício.
- **Kafka multi-broker / replication factor > 1** no compose — um broker é
  suficiente para ilustrar partição/chave local; réplicas fazem parte da
  topologia de produção, não do exercício de dedup/ordem.
- **Schema registry (Avro/Protobuf)** — eventos tratados como JSON
  implícito; validação de schema é preocupação de contrato de API, fora do
  núcleo de domínio.
