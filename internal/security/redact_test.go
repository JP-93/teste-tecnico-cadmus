package security

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
)

func newLogger(buf *bytes.Buffer) *slog.Logger {
	base := slog.NewTextHandler(buf, nil)
	return slog.New(NewRedactingHandler(base))
}

func TestRedactingHandler_SensitiveFieldsAreMasked(t *testing.T) {
	var buf bytes.Buffer
	logger := newLogger(&buf)

	logger.Info("pagamento processado",
		"cpf", "12345678901",
		"pan", "4111111111111111",
		"card_number", "5500000000000004",
		"email", "usuario@example.com",
		"token", "abcdef123456",
		"transaction_id", "tx-42",
	)

	out := buf.String()

	for _, raw := range []string{
		"12345678901",
		"4111111111111111",
		"5500000000000004",
		"usuario@example.com",
		"abcdef123456",
	} {
		if strings.Contains(out, raw) {
			t.Errorf("valor sensivel vazou em texto claro no log: %q\nlog: %s", raw, out)
		}
	}


	if !strings.Contains(out, "8901") { // fim do cpf
		t.Errorf("esperava preservar os ultimos 4 digitos do cpf no log: %s", out)
	}
	if !strings.Contains(out, "1111") { // fim do pan
		t.Errorf("esperava preservar os ultimos 4 digitos do pan no log: %s", out)
	}
}

func TestRedactingHandler_NonSensitiveFieldPreserved(t *testing.T) {
	var buf bytes.Buffer
	logger := newLogger(&buf)

	logger.Info("evento recebido", "transaction_id", "tx-42", "status", "AUTORIZADA")

	out := buf.String()
	if !strings.Contains(out, "tx-42") {
		t.Errorf("campo nao sensivel transaction_id foi alterado: %s", out)
	}
	if !strings.Contains(out, "AUTORIZADA") {
		t.Errorf("campo nao sensivel status foi alterado: %s", out)
	}
}

func TestRedactingHandler_RedactsAttrsAddedViaWith(t *testing.T) {
	var buf bytes.Buffer
	logger := newLogger(&buf).With("cpf", "98765432100")

	logger.Info("consulta de titular")

	out := buf.String()
	if strings.Contains(out, "98765432100") {
		t.Errorf("cpf vazou via logger.With: %s", out)
	}
	if !strings.Contains(out, "2100") {
		t.Errorf("esperava preservar os ultimos 4 digitos: %s", out)
	}
}

func TestRedactingHandler_Enabled_DelegatesToNext(t *testing.T) {
	var buf bytes.Buffer
	base := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})
	h := NewRedactingHandler(base)

	if h.Enabled(context.Background(), slog.LevelInfo) {
		t.Errorf("Info deveria estar desabilitado quando o handler base exige Warn")
	}
	if !h.Enabled(context.Background(), slog.LevelWarn) {
		t.Errorf("Warn deveria estar habilitado")
	}
}
