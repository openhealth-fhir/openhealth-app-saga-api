-- Immutable stream header and transition log. The projection can be rebuilt without sending commands.
CREATE TABLE oh_saga_stream (
  id VARCHAR(26) PRIMARY KEY, actor VARCHAR(255) NOT NULL, request_id VARCHAR(64) NOT NULL,
  plan TEXT NOT NULL, UNIQUE(actor, request_id)
);
CREATE TABLE oh_saga_event (
  saga_id VARCHAR(26) NOT NULL REFERENCES oh_saga_stream(id), revision INT NOT NULL,
  phase VARCHAR(24) NOT NULL, position_no INT NOT NULL, cause VARCHAR(32) NOT NULL, occurred_at BIGINT NOT NULL,
  PRIMARY KEY(saga_id,revision)
);
CREATE TABLE oh_saga (
  id VARCHAR(26) PRIMARY KEY REFERENCES oh_saga_stream(id), phase VARCHAR(24) NOT NULL,
  position_no INT NOT NULL, revision INT NOT NULL, deadline BIGINT NOT NULL
);
CREATE INDEX oh_saga_deadline ON oh_saga(phase,deadline);
CREATE TABLE oh_saga_outbox (
  command_id VARCHAR(64) PRIMARY KEY, saga_id VARCHAR(26) NOT NULL REFERENCES oh_saga_stream(id),
  payload BYTEA NOT NULL, due BIGINT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, done BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX oh_saga_due ON oh_saga_outbox(done,due);
