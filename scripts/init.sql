-- init.sql
-- Executed automatically by the official postgres image on first container start
-- (mounted into /docker-entrypoint-initdb.d/). The application ALSO creates this
-- table defensively on startup (CREATE TABLE IF NOT EXISTS) so the app works even
-- against a pre-existing Postgres instance that skipped this init script.

CREATE TABLE IF NOT EXISTS invoices (
    invoice_id   VARCHAR(255) PRIMARY KEY,
    package_id   VARCHAR(255) NOT NULL,
    customer_id  VARCHAR(255),
    amount       NUMERIC(12, 2) NOT NULL,
    status       VARCHAR(50) NOT NULL DEFAULT 'ISSUED',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_invoices_invoice_id UNIQUE (invoice_id)
);

CREATE INDEX IF NOT EXISTS idx_invoices_package_id ON invoices (package_id);
