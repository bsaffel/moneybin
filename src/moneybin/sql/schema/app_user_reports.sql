/* User-created saved reports, evaluated at query time. All mutations route through UserReportsRepo to emit paired app.audit_log rows per app-integrity-invariant.md. */
CREATE TABLE IF NOT EXISTS app.user_reports (
    report_id VARCHAR PRIMARY KEY, -- Namespaced letter-led saved-report identity ('user:r' + uuid4().hex[:12]); the audit target and the identity that survives a rename
    name VARCHAR NOT NULL UNIQUE, -- User-facing report name; the handle every lifecycle operation takes, resolved to report_id at the service boundary
    description VARCHAR, -- Agent-visible summary of what the report answers
    query_sql VARCHAR NOT NULL, -- User-authored read-only SELECT carrying $name placeholders bound at run time
    params JSON NOT NULL DEFAULT '[]', -- Declared ParamSpec list: name, annotation, optional default and help
    semantics JSON NOT NULL, -- ReportSemantics fields, explicitly unknown for an arbitrary user query
    is_active BOOLEAN NOT NULL DEFAULT true, -- False archives the report: hidden from the default catalog, still runnable by name
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, -- Saved-report creation timestamp
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP -- Last saved-report mutation timestamp
);
