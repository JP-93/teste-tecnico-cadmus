# ADR 0003: postura de mitigação do incidente sob causa raiz incerta

## Status
Aceito. A análise completa do incidente (hipóteses, como confirmar/refutar
cada uma) está no README — este ADR registra apenas a *decisão de postura*,
não a investigação.

## Contexto
Às 03:10, sob pico 3x de uma campanha de parceiro: lag de consumo cresce
continuamente, p99 de liquidação sobe de 200ms para segundos, e o
antifraude reporta duplicatas. A causa raiz mais provável (rebalance storm:
processamento estoura `max.poll.interval.ms` sob carga → rebalance →
reentrega de offsets não commitados → duplicatas + lag) ainda não está
confirmada no momento em que a mitigação precisa começar — não dá pra
esperar uma investigação completa às 3h da manhã com o sistema degradando.

## Decisão
Mitigar em ordem de **menor risco / mais rápido de reverter primeiro**,
sem esperar confirmação completa da causa raiz, e validar cada passo antes
do próximo:

1. **Reduzir `max.poll.records`** (config do consumer, redeploy sem mudança
   de código) — encolhe o lote processado por poll, reduzindo a chance de
   estourar `max.poll.interval.ms` mesmo se o processamento por evento
   continuar lento. Reversível em minutos, não muda comportamento de
   negócio.
2. **Circuit breaker na dependência lenta** (se identificada — ex.: uma
   chamada síncrona a um serviço de antifraude ou score de risco no caminho
   de liquidação) — evita que uma dependência degradada trave o consumer
   inteiro. Preserva disponibilidade (falha rápido / degrada
   graciosamente) em vez de acumular lag indefinidamente.
3. **Rate-limit no parceiro** — último recurso, porque impacta diretamente
   o volume de negócio do parceiro que gerou a campanha. Só depois que 1 e
   2 não normalizaram o p99, porque é a mitigação com maior custo de
   negócio e a mais difícil de reverter sem uma conversa com o parceiro.

Cada passo é aplicado e observado (lag, p99, taxa de duplicata reportada
pelo antifraude) antes de decidir se o próximo é necessário — não aplicamos
os três de uma vez, porque isso destrói a capacidade de saber qual
mitigação realmente resolveu o problema.

## Consequências
- Positivo: a produção para de degradar em minutos, sem esperar o
  diagnóstico definitivo — a arquitetura já é *at-least-once com
  idempotência* (ADR 0002), então duplicatas durante o incidente não
  corrompem estado, só geram trabalho extra e ruído no antifraude.
- Positivo: cada passo aplicado gera um sinal que ajuda a confirmar ou
  refutar a hipótese de rebalance storm (ex.: se reduzir
  `max.poll.records` já normaliza o lag, isso é evidência forte a favor da
  hipótese).
- Negativo: mitigar antes de confirmar a causa raiz corre o risco de tratar
  sintoma, não causa — por isso o passo 1 é escolhido por ser barato e
  reversível o suficiente para "errar rápido e sem custo" caso a hipótese
  esteja errada.
