-- LedgerFlow PostgreSQL Schema
-- Immutable double-entry ledger: no UPDATE/DELETE ever, only INSERT

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ─── ACCOUNTS ────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS accounts (
    id            UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name          VARCHAR(255) NOT NULL,
    type          VARCHAR(50)  NOT NULL CHECK (type IN ('asset','liability','equity','revenue','expense')),
    currency      CHAR(3)      NOT NULL DEFAULT 'USD',
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    metadata      JSONB        NOT NULL DEFAULT '{}'
);

CREATE INDEX idx_accounts_type ON accounts(type);

-- ─── TRANSACTIONS ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS transactions (
    id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    idempotency_key  VARCHAR(255) UNIQUE NOT NULL,
    status           VARCHAR(50)  NOT NULL DEFAULT 'pending'
                         CHECK (status IN ('pending','processing','settled','failed','reversed')),
    amount           NUMERIC(20,8) NOT NULL CHECK (amount > 0),
    currency         CHAR(3)      NOT NULL DEFAULT 'USD',
    payer_account_id UUID         NOT NULL REFERENCES accounts(id),
    payee_account_id UUID         NOT NULL REFERENCES accounts(id),
    description      TEXT,
    metadata         JSONB        NOT NULL DEFAULT '{}',
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    settled_at       TIMESTAMPTZ,
    CONSTRAINT different_accounts CHECK (payer_account_id != payee_account_id)
);

CREATE INDEX idx_transactions_payer    ON transactions(payer_account_id, created_at DESC);
CREATE INDEX idx_transactions_payee    ON transactions(payee_account_id, created_at DESC);
CREATE INDEX idx_transactions_status   ON transactions(status);
CREATE INDEX idx_transactions_idem     ON transactions(idempotency_key);
CREATE INDEX idx_transactions_created  ON transactions(created_at DESC);

-- ─── JOURNAL ENTRIES ──────────────────────────────────────────────────────────
-- Every transaction produces exactly two balanced journal entries (debit + credit)
CREATE TABLE IF NOT EXISTS journal_entries (
    id             UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    transaction_id UUID        NOT NULL REFERENCES transactions(id),
    account_id     UUID        NOT NULL REFERENCES accounts(id),
    entry_type     VARCHAR(10) NOT NULL CHECK (entry_type IN ('debit','credit')),
    amount         NUMERIC(20,8) NOT NULL CHECK (amount > 0),
    currency       CHAR(3)     NOT NULL DEFAULT 'USD',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    memo           TEXT
);

CREATE INDEX idx_journal_account_time ON journal_entries(account_id, created_at DESC);
CREATE INDEX idx_journal_transaction  ON journal_entries(transaction_id);

-- ─── RECONCILIATION RUNS ─────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS reconciliation_runs (
    id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    network             VARCHAR(50)  NOT NULL CHECK (network IN ('visa','mastercard','amex')),
    run_date            DATE         NOT NULL,
    total_records       INTEGER      NOT NULL DEFAULT 0,
    matched_records     INTEGER      NOT NULL DEFAULT 0,
    discrepancy_count   INTEGER      NOT NULL DEFAULT 0,
    total_volume        NUMERIC(20,8) NOT NULL DEFAULT 0,
    match_rate          NUMERIC(5,4),
    status              VARCHAR(50)  NOT NULL DEFAULT 'running'
                            CHECK (status IN ('running','completed','failed')),
    started_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    completed_at        TIMESTAMPTZ,
    metadata            JSONB        NOT NULL DEFAULT '{}'
);

CREATE INDEX idx_recon_runs_date    ON reconciliation_runs(run_date DESC);
CREATE INDEX idx_recon_runs_network ON reconciliation_runs(network);

-- ─── RECONCILIATION DISCREPANCIES ────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS reconciliation_discrepancies (
    id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    run_id              UUID         NOT NULL REFERENCES reconciliation_runs(id),
    transaction_id      UUID         REFERENCES transactions(id),
    external_ref        VARCHAR(255),
    discrepancy_type    VARCHAR(50)  NOT NULL
                            CHECK (discrepancy_type IN (
                                'missing_settlement','amount_mismatch',
                                'duplicate_settlement','missing_internal'
                            )),
    internal_amount     NUMERIC(20,8),
    external_amount     NUMERIC(20,8),
    delta               NUMERIC(20,8),
    resolved            BOOLEAN      NOT NULL DEFAULT FALSE,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    notes               TEXT
);

CREATE INDEX idx_discrepancies_run  ON reconciliation_discrepancies(run_id);
CREATE INDEX idx_discrepancies_type ON reconciliation_discrepancies(discrepancy_type);

-- ─── CHARGEBACK EVENTS ───────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS chargeback_events (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    transaction_id  UUID        NOT NULL REFERENCES transactions(id),
    state           VARCHAR(50) NOT NULL
                        CHECK (state IN (
                            'initiated','evidence_submitted','disputed',
                            'resolved_won','resolved_lost'
                        )),
    reason          VARCHAR(255) NOT NULL,
    amount          NUMERIC(20,8) NOT NULL,
    currency        CHAR(3)     NOT NULL DEFAULT 'USD',
    initiated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deadline_at     TIMESTAMPTZ NOT NULL DEFAULT (NOW() + INTERVAL '7 days'),
    resolved_at     TIMESTAMPTZ,
    metadata        JSONB       NOT NULL DEFAULT '{}'
);

CREATE INDEX idx_chargebacks_txn      ON chargeback_events(transaction_id);
CREATE INDEX idx_chargebacks_state    ON chargeback_events(state);
CREATE INDEX idx_chargebacks_deadline ON chargeback_events(deadline_at) WHERE state NOT IN ('resolved_won','resolved_lost');

-- ─── CHARGEBACK STATE TRANSITIONS (audit log) ────────────────────────────────
CREATE TABLE IF NOT EXISTS chargeback_transitions (
    id             UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    chargeback_id  UUID        NOT NULL REFERENCES chargeback_events(id),
    from_state     VARCHAR(50),
    to_state       VARCHAR(50) NOT NULL,
    actor          VARCHAR(255),
    notes          TEXT,
    occurred_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_cb_transitions_cb ON chargeback_transitions(chargeback_id);

-- ─── TRIGGER: enforce ledger balance ─────────────────────────────────────────
-- After inserting journal entries, verify debits == credits per transaction
CREATE OR REPLACE FUNCTION check_ledger_balance()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
    v_debit_sum  NUMERIC;
    v_credit_sum NUMERIC;
BEGIN
    SELECT
        COALESCE(SUM(amount) FILTER (WHERE entry_type = 'debit'),  0),
        COALESCE(SUM(amount) FILTER (WHERE entry_type = 'credit'), 0)
    INTO v_debit_sum, v_credit_sum
    FROM journal_entries
    WHERE transaction_id = NEW.transaction_id;

    -- Allow partial inserts; only reject if both sides are present and unbalanced
    IF v_debit_sum > 0 AND v_credit_sum > 0 AND v_debit_sum != v_credit_sum THEN
        RAISE EXCEPTION 'Ledger imbalance on transaction %: debit=% credit=%',
            NEW.transaction_id, v_debit_sum, v_credit_sum;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_check_ledger_balance
    AFTER INSERT ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION check_ledger_balance();

-- ─── TRIGGER: prevent mutations on journal_entries ───────────────────────────
CREATE OR REPLACE FUNCTION prevent_journal_mutation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'journal_entries are immutable — no UPDATE or DELETE allowed';
END;
$$;

CREATE TRIGGER trg_immutable_journal
    BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION prevent_journal_mutation();

-- ─── TRIGGER: prevent mutations on transactions ───────────────────────────────
CREATE OR REPLACE FUNCTION prevent_transaction_mutation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.id IS NOT NULL AND (
        OLD.idempotency_key != NEW.idempotency_key OR
        OLD.amount          != NEW.amount          OR
        OLD.payer_account_id != NEW.payer_account_id OR
        OLD.payee_account_id != NEW.payee_account_id
    ) THEN
        RAISE EXCEPTION 'Core transaction fields are immutable';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_immutable_transaction
    BEFORE UPDATE ON transactions
    FOR EACH ROW EXECUTE FUNCTION prevent_transaction_mutation();

-- ─── SEED ACCOUNTS ───────────────────────────────────────────────────────────
INSERT INTO accounts (id, name, type, currency) VALUES
    ('00000000-0000-0000-0000-000000000001', 'System Revenue Account',   'revenue',   'USD'),
    ('00000000-0000-0000-0000-000000000002', 'System Liability Account', 'liability', 'USD'),
    ('00000000-0000-0000-0000-000000000003', 'Alice Anderson',           'asset',     'USD'),
    ('00000000-0000-0000-0000-000000000004', 'Bob Baker',                'asset',     'USD'),
    ('00000000-0000-0000-0000-000000000005', 'Carol Chen',               'asset',     'USD'),
    ('00000000-0000-0000-0000-000000000006', 'David Davis',              'asset',     'USD'),
    ('00000000-0000-0000-0000-000000000007', 'Eve Evans',                'asset',     'USD'),
    ('00000000-0000-0000-0000-000000000008', 'Frank Foster',             'asset',     'USD'),
    ('00000000-0000-0000-0000-000000000009', 'Grace Garcia',             'asset',     'USD'),
    ('00000000-0000-0000-0000-000000000010', 'Henry Harris',             'asset',     'USD')
ON CONFLICT (id) DO NOTHING;
