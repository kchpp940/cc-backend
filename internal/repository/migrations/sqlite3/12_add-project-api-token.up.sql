CREATE TABLE IF NOT EXISTS project_api_token (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    token_hash  VARCHAR(255) NOT NULL UNIQUE,
    project     VARCHAR(255) NOT NULL,
    scope       VARCHAR(16)  NOT NULL DEFAULT 'ro' CHECK(scope IN ('ro', 'rw')),
    expires_at  BIGINT       NOT NULL,
    created_by  VARCHAR(255) NOT NULL,
    created_at  BIGINT       NOT NULL,
    label       VARCHAR(255) NOT NULL DEFAULT '',
    FOREIGN KEY (created_by) REFERENCES hpc_user (username) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_project_api_token_project ON project_api_token (project);
CREATE INDEX IF NOT EXISTS idx_project_api_token_hash ON project_api_token (token_hash);
