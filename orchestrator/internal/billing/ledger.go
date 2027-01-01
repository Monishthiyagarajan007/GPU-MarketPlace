package billing

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "github.com/lib/pq"
)

type LedgerManager struct {
	db *sql.DB
}

type User struct {
	ID        string    `json:"id"`
	Username  string    `json:"username"`
	Role      string    `json:"role"`
	Balance   float64   `json:"balance"`
	CreatedAt time.Time `json:"created_at"`
}

type JobRecord struct {
	ID           string    `json:"id"`
	DeveloperID  string    `json:"developer_id"`
	HostID       string    `json:"host_id"`
	DockerImage  string    `json:"docker_image"`
	Command      string    `json:"command"`
	Status       string    `json:"status"`
	RequiredVRAM int64     `json:"required_vram_mb"`
	Cost         float64   `json:"cost"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type LedgerEntry struct {
	ID          int64     `json:"id"`
	JobID       string    `json:"job_id"`
	FromUserID  string    `json:"from_user_id"`
	ToUserID    string    `json:"to_user_id"`
	Amount      float64   `json:"amount"`
	Description string    `json:"description"`
	CreatedAt   time.Time `json:"created_at"`
}

func NewLedgerManager(dataSourceName string) (*LedgerManager, error) {
	db, err := sql.Open("postgres", dataSourceName)
	if err != nil {
		return nil, fmt.Errorf("failed to open postgres db: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping postgres db: %w", err)
	}

	mgr := &LedgerManager{db: db}
	if err := mgr.initSchema(); err != nil {
		return nil, fmt.Errorf("failed to initialize ledger schema: %w", err)
	}

	return mgr, nil
}

func (m *LedgerManager) initSchema() error {
	ctx := context.Background()
	queries := []string{
		`CREATE TABLE IF NOT EXISTS users (
			id VARCHAR(64) PRIMARY KEY,
			username VARCHAR(128) NOT NULL UNIQUE,
			role VARCHAR(32) NOT NULL,
			balance DECIMAL(12,2) NOT NULL DEFAULT 0.00,
			created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE TABLE IF NOT EXISTS jobs (
			id VARCHAR(64) PRIMARY KEY,
			developer_id VARCHAR(64) REFERENCES users(id),
			host_id VARCHAR(64) NOT NULL,
			docker_image VARCHAR(256) NOT NULL,
			command TEXT NOT NULL,
			status VARCHAR(32) NOT NULL,
			required_vram_mb BIGINT NOT NULL,
			cost DECIMAL(12,2) NOT NULL DEFAULT 0.00,
			created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE TABLE IF NOT EXISTS ledger_entries (
			id SERIAL PRIMARY KEY,
			job_id VARCHAR(64) REFERENCES jobs(id),
			from_user_id VARCHAR(64),
			to_user_id VARCHAR(64),
			amount DECIMAL(12,2) NOT NULL,
			description TEXT,
			created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
		);`,
	}

	for _, q := range queries {
		if _, err := m.db.ExecContext(ctx, q); err != nil {
			return err
		}
	}

	_, err := m.db.ExecContext(ctx, `
		INSERT INTO users (id, username, role, balance)
		VALUES ('dev-test-1', 'test_developer', 'developer', 500.00)
		ON CONFLICT (id) DO NOTHING;
	`)
	if err != nil {
		return err
	}

	_, err = m.db.ExecContext(ctx, `
		INSERT INTO users (id, username, role, balance)
		VALUES ('host-default-1', 'default_host', 'host', 0.00)
		ON CONFLICT (id) DO NOTHING;
	`)
	return err
}

// LockEscrowAndCreateJob performs ACID transaction locking developer balance (SELECT FOR UPDATE)
func (m *LedgerManager) LockEscrowAndCreateJob(ctx context.Context, jobID, devID, hostID, image, cmd string, vramMb int64, estimatedCost float64) error {
	tx, err := m.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var balance float64
	err = tx.QueryRowContext(ctx, `SELECT balance FROM users WHERE id = $1 FOR UPDATE`, devID).Scan(&balance)
	if err != nil {
		return fmt.Errorf("developer not found: %w", err)
	}

	if balance < estimatedCost {
		return fmt.Errorf("insufficient balance: have ₹%.2f, estimated cost ₹%.2f", balance, estimatedCost)
	}

	_, err = tx.ExecContext(ctx, `UPDATE users SET balance = balance - $1 WHERE id = $2`, estimatedCost, devID)
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO jobs (id, developer_id, host_id, docker_image, command, status, required_vram_mb, cost, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, 'RUNNING', $6, $7, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
	`, jobID, devID, hostID, image, cmd, vramMb, estimatedCost)
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO ledger_entries (job_id, from_user_id, to_user_id, amount, description)
		VALUES ($1, $2, 'ESCROW', $3, 'Escrow lock for job execution')
	`, jobID, devID, estimatedCost)
	if err != nil {
		return err
	}

	return tx.Commit()
}

// SettleJob completes job settlement (85% to host, 15% platform fee)
func (m *LedgerManager) SettleJob(ctx context.Context, jobID, hostID string, finalCost float64) error {
	tx, err := m.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	_, err = tx.ExecContext(ctx, `
		INSERT INTO users (id, username, role, balance)
		VALUES ($1, $2, 'host', 0.00)
		ON CONFLICT (id) DO NOTHING;
	`, hostID, fmt.Sprintf("host_%s", hostID))
	if err != nil {
		return err
	}

	hostShare := finalCost * 0.85
	platformShare := finalCost * 0.15

	_, err = tx.ExecContext(ctx, `UPDATE users SET balance = balance + $1 WHERE id = $2`, hostShare, hostID)
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(ctx, `UPDATE jobs SET status = 'COMPLETED', cost = $1, updated_at = CURRENT_TIMESTAMP WHERE id = $2`, finalCost, jobID)
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO ledger_entries (job_id, from_user_id, to_user_id, amount, description)
		VALUES ($1, 'ESCROW', $2, $3, 'Host settlement (85% payout)')
	`, jobID, hostID, hostShare)
	if err != nil {
		return err
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO ledger_entries (job_id, from_user_id, to_user_id, amount, description)
		VALUES ($1, 'ESCROW', 'PLATFORM', $2, 'Platform fee (15%)')
	`, jobID, platformShare)
	if err != nil {
		return err
	}

	return tx.Commit()
}

func (m *LedgerManager) GetJob(ctx context.Context, jobID string) (*JobRecord, error) {
	var j JobRecord
	err := m.db.QueryRowContext(ctx, `
		SELECT id, developer_id, host_id, docker_image, command, status, required_vram_mb, cost, created_at, updated_at
		FROM jobs WHERE id = $1
	`, jobID).Scan(&j.ID, &j.DeveloperID, &j.HostID, &j.DockerImage, &j.Command, &j.Status, &j.RequiredVRAM, &j.Cost, &j.CreatedAt, &j.UpdatedAt)
	if err != nil {
		return nil, err
	}
	return &j, nil
}

func (m *LedgerManager) GetUsers(ctx context.Context) ([]User, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT id, username, role, balance, created_at FROM users`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var users []User
	for rows.Next() {
		var u User
		if err := rows.Scan(&u.ID, &u.Username, &u.Role, &u.Balance, &u.CreatedAt); err != nil {
			return nil, err
		}
		users = append(users, u)
	}
	return users, nil
}

func (m *LedgerManager) GetLedgerEntries(ctx context.Context) ([]LedgerEntry, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT id, job_id, from_user_id, to_user_id, amount, description, created_at FROM ledger_entries ORDER BY id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []LedgerEntry
	for rows.Next() {
		var e LedgerEntry
		var jobID sql.NullString
		var fromUser, toUser sql.NullString
		if err := rows.Scan(&e.ID, &jobID, &fromUser, &toUser, &e.Amount, &e.Description, &e.CreatedAt); err != nil {
			return nil, err
		}
		if jobID.Valid {
			e.JobID = jobID.String
		}
		if fromUser.Valid {
			e.FromUserID = fromUser.String
		}
		if toUser.Valid {
			e.ToUserID = toUser.String
		}
		entries = append(entries, e)
	}
	return entries, nil
}

