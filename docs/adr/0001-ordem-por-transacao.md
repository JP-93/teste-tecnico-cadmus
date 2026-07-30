# ADR 0001: ordem por transação via chave de partição + guarda de sequence

## Status
Aceito.

## Contexto
O Kafka garante ordem apenas dentro de uma partição, não no tópico como um
todo. Precisamos que os eventos de uma mesma transação (CRIADA, AUTORIZADA,
LIQUIDADA/REJEITADA) sejam sempre processados na ordem correta, mesmo que o
tópico tenha várias partições para permitir paralelismo entre transações
diferentes.

## Decisão
- O producer usa `transaction_id` como chave de partição. O Kafka aplica um
  hash consistente da chave, então todo evento da mesma transação cai
  sempre na mesma partição — e dentro de uma partição, ordem de produção é
  preservada.
- Isso garante ordem *na entrega*, mas não ordem *no processamento*: retries
  do producer, múltiplos produtores para a mesma transação, ou reentrega do
  Kafka ainda podem fazer um evento antigo chegar depois de um mais novo do
  ponto de vista do consumer.
- Por isso a máquina de estados (`internal/payment.Decide`) tem uma segunda
  guarda: cada evento carrega `Sequence` monotônico por transação, e
  qualquer evento com `Sequence <= LastSequence` do snapshot é descartado
  como *stale* (não é erro, é o comportamento esperado). Isso torna o
  processamento correto mesmo quando a garantia de ordem da partição, por
  algum motivo, falha.

## Consequências
- Positivo: a garantia de ordem não depende de uma única camada de defesa —
  chave de partição faz o trabalho pesado (ordem quase sempre correta na
  prática), e o guard de sequence é a rede de segurança que torna o sistema
  correto mesmo no caso raro em que a primeira camada falha.
- Positivo: o guard de sequence funciona mesmo sem estado externo de
  ordenação (não precisa de um buffer de reordenação) — é uma comparação O(1)
  contra o último snapshot.
- Negativo: 12 partições para um tópico com potencialmente milhões de
  transações significa muitas transações por partição. Isso é aceitável
  porque o paralelismo desejado é entre *partições* (throughput agregado),
  não a garantia de que cada transação tem sua "fila" isolada — o guard de
  sequence é o que garante a corretude por transação, não o isolamento
  físico da partição.
- Negativo: se o volume de transações crescer o suficiente para saturar 12
  consumers, é preciso aumentar o número de partições — e isso *muda* o
  hash de `transaction_id -> partição` para transações futuras (não para o
  histórico já produzido). Repartição precisa ser um evento planejado, não
  incidental.
