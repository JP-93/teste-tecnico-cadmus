# ADR 0002: exactly-once efetivo via dedup + commit tardio do offset

## Status
Aceito.

## Contexto
Kafka nativamente entrega *at-least-once* nesta topologia (sem transações
Kafka-a-Kafka fim a fim, que aqui seriam overkill para um único
consumer group escrevendo em Postgres). "Exactly-once" processando eventos
externos é, na prática, sempre *at-least-once na entrega* + *idempotência no
processamento* — não existe exactly-once de entrega de graça sem acoplar o
producer, o broker e o consumer numa transação distribuída, o que não se
justifica aqui.

## Decisão
- **Commit tardio do offset**: o offset de um evento só é commitado depois
  que o processamento termina (aplicado, descartado como *stale*, ou
  enviado à DLQ). Nunca commitamos antes de saber o resultado — se
  commitássemos cedo e o processo caísse no meio, o evento seria perdido
  para sempre (at-most-once), o que é pior que duplicata para um sistema de
  pagamento.
- **Dedup em duas camadas independentes**, cada uma cobrindo um cenário que
  a outra não cobre sozinha:
  1. `internal/idempotency.Barrier` — dedup por `EventID`, checado *antes*
     de tocar no estado. Barata, e é a defesa relevante sob uma tempestade
     de redelivery (evita reprocessar o mesmo evento N vezes contra o
     StateStore quando ele já é o gargalo).
  2. Guard de `Sequence` em `payment.Decide` — dedup por conteúdo semântico
     (mesma transação, sequence já aplicada), que funciona mesmo se o
     `EventID` mudar entre reenvios (ex.: um retry do producer que gera um
     novo `EventID` para o mesmo evento de domínio).
- **Trade-off aceito**: se o processo cair entre marcar o `EventID` como
  visto e persistir o novo snapshot, esse evento fica "visto" sem o estado
  ter sido salvo — uma redelivery subsequente do mesmo `EventID` seria
  tratada como duplicata e o evento se perderia. Em produção isso se
  resolve fazendo o `INSERT` do dedup e o `UPDATE` do estado na mesma
  transação Postgres (atomicidade real via banco). No núcleo ilustrativo
  deste repositório, as duas operações não são atômicas entre si — ver
  comentário em `internal/processing/processor.go` e a seção "o que ficou
  de fora" do README.

## Consequências
- Positivo: o Processor nunca aplica o mesmo evento duas vezes no
  StateStore (prova disso é `TestProcessor_Redelivery_DoesNotCorruptState`).
- Positivo: consumidores internos (antifraude, extrato, conciliação) que
  também dedupam por `EventID` do lado deles ganham uma segunda rede de
  segurança fim a fim, sem precisar coordenar com o producer.
- Negativo: duas tabelas/estruturas de dedup para manter (barreira de
  EventID + snapshot com LastSequence) é mais estado do que uma única
  fonte de verdade — decisão consciente de robustez em troca de
  simplicidade máxima.
