package cnpg

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	connectTimeout  = 10 * time.Second
	applicationName = "openeverest-plugin-branching"
	caCertKey       = "ca.crt"
	// SQLSTATE object_in_use: CREATE DATABASE's source has other sessions.
	sqlStateObjectInUse = "55006"
)

// serverInfo describes the PostgreSQL server.
type serverInfo struct {
	versionNum int
	version    string
	// configCopyMethod is file_copy_method in the server's configuration,
	// which standbys replay branches with. Empty before PostgreSQL 18.
	configCopyMethod string
}

const serverQuery = `
SELECT current_setting('server_version_num')::int,
       split_part(current_setting('server_version'), ' ', 1),
       COALESCE((SELECT reset_val FROM pg_catalog.pg_settings WHERE name = 'file_copy_method'), '')`

// dbInfo is a database as the catalog reports it.
type dbInfo struct {
	oid        int64
	name       string
	owner      string
	ownerSuper bool
	comment    string
	// sizeBytes is nil when the session may not connect to the database.
	sizeBytes *int64
}

const databasesQuery = `
SELECT d.oid::int8, d.datname, r.rolname, r.rolsuper,
       COALESCE(pg_catalog.shobj_description(d.oid, 'pg_database'), ''),
       CASE WHEN $2 AND d.datallowconn AND has_database_privilege(d.oid, 'CONNECT')
            THEN pg_catalog.pg_database_size(d.oid) END
FROM pg_catalog.pg_database d
JOIN pg_catalog.pg_roles r ON r.oid = d.datdba
WHERE $1::text IS NULL OR d.datname = $1
ORDER BY d.datname`

// Client sessions of other users connected to a database. The branching
// role can't terminate superusers' sessions; CREATE DATABASE terminates
// autovacuum workers itself.
const otherSessionsFilter = `
FROM pg_catalog.pg_stat_activity a
WHERE a.datname = $1 AND a.pid <> pg_backend_pid() AND a.backend_type = 'client backend'
  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.oid = a.usesysid AND r.rolsuper)`

// session is a connection to an instance, to run catalog queries and
// database-level commands.
type session interface {
	server(ctx context.Context) (serverInfo, error)
	// databases lists the databases, or only name when it's set; with
	// sizes, it reads their size too.
	databases(ctx context.Context, name string, sizes bool) ([]dbInfo, error)
	// existingRoles returns which of the roles exist.
	existingRoles(ctx context.Context, names []string) ([]string, error)
	// canActAs reports whether the session's role can SET ROLE to role.
	canActAs(ctx context.Context, role string) (bool, error)
	otherSessions(ctx context.Context, database string) (int, error)
	terminateOtherSessions(ctx context.Context, database string) (int, error)
	// cloneDatabase copies source into a new database with file_copy_method = clone.
	cloneDatabase(ctx context.Context, name, source, owner string) error
	commentDatabase(ctx context.Context, name, comment string) error
	dropDatabase(ctx context.Context, name string) error
	renameDatabase(ctx context.Context, from, to string) error
	// clearComment removes a database's comment, e.g. a branch's marker.
	clearComment(ctx context.Context, name string) error
	// currentLSN is the primary's current WAL position.
	currentLSN(ctx context.Context) (string, error)
	// replayedTo reports whether a standby has replayed WAL up to lsn.
	replayedTo(ctx context.Context, lsn string) (bool, error)
	checkpoint(ctx context.Context) error
	close(ctx context.Context)
}

// dialer connects to the cluster's primary as a user.
type dialer func(ctx context.Context, c cluster, database, user, password string) (session, error)

// database returns one database, or nil when it doesn't exist.
func database(ctx context.Context, s session, name string) (*dbInfo, error) {
	dbs, err := s.databases(ctx, name, false)
	if err != nil || len(dbs) == 0 {
		return nil, err
	}
	return &dbs[0], nil
}

func isObjectInUse(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == sqlStateObjectInUse
}

type pgxSession struct {
	conn *pgx.Conn
}

// pgxDialer connects over TLS verified against the cluster's CA.
func pgxDialer(reader client.Reader) dialer {
	return func(ctx context.Context, c cluster, database, user, password string) (session, error) {
		dsn := url.URL{
			Scheme:   "postgres",
			User:     url.UserPassword(user, password),
			Host:     net.JoinHostPort(cmp.Or(c.addr, c.host), postgresPort),
			Path:     "/" + database,
			RawQuery: url.Values{"sslmode": {"require"}}.Encode(),
		}
		cfg, err := pgx.ParseConfig(dsn.String())
		if err != nil {
			return nil, fmt.Errorf("postgres connection config: %w", err)
		}
		cfg.ConnectTimeout = connectTimeout
		cfg.RuntimeParams["application_name"] = applicationName
		var ca corev1.Secret
		if err := reader.Get(ctx, client.ObjectKey{Namespace: c.namespace, Name: c.caSecret}, &ca); err != nil {
			return nil, fmt.Errorf("get CA secret %q: %w", c.caSecret, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(ca.Data[caCertKey]) {
			return nil, fmt.Errorf("CA secret %q has no valid %s", c.caSecret, caCertKey)
		}
		cfg.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool, ServerName: c.host}
		cfg.Fallbacks = nil
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			return nil, fmt.Errorf("connect to PostgreSQL as %s: %w", user, err)
		}
		return &pgxSession{conn: conn}, nil
	}
}

// loginCredentials returns the first credentials found in the cluster's
// login Secrets: the application owner's, or the superuser's.
func loginCredentials(ctx context.Context, reader client.Reader, c cluster) (string, string, error) {
	for _, name := range c.loginSecrets {
		var secret corev1.Secret
		err := reader.Get(ctx, client.ObjectKey{Namespace: c.namespace, Name: name}, &secret)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return "", "", fmt.Errorf("get credentials secret %q: %w", name, err)
		}
		user, password := string(secret.Data["username"]), string(secret.Data["password"])
		if user != "" && password != "" {
			return user, password, nil
		}
	}
	return "", "", errors.New("no PostgreSQL credentials to read the databases with")
}

func ident(name string) string {
	return pgx.Identifier{name}.Sanitize()
}

func literal(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func (s *pgxSession) server(ctx context.Context) (serverInfo, error) {
	var info serverInfo
	err := s.conn.QueryRow(ctx, serverQuery).Scan(&info.versionNum, &info.version, &info.configCopyMethod)
	if err != nil {
		return info, fmt.Errorf("read server version: %w", err)
	}
	return info, nil
}

func (s *pgxSession) databases(ctx context.Context, name string, sizes bool) ([]dbInfo, error) {
	var filter *string
	if name != "" {
		filter = &name
	}
	rows, err := s.conn.Query(ctx, databasesQuery, filter, sizes)
	if err != nil {
		return nil, fmt.Errorf("list databases: %w", err)
	}
	dbs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (dbInfo, error) {
		var d dbInfo
		err := row.Scan(&d.oid, &d.name, &d.owner, &d.ownerSuper, &d.comment, &d.sizeBytes)
		return d, err
	})
	if err != nil {
		return nil, fmt.Errorf("list databases: %w", err)
	}
	return dbs, nil
}

func (s *pgxSession) existingRoles(ctx context.Context, names []string) ([]string, error) {
	rows, err := s.conn.Query(ctx, "SELECT rolname FROM pg_catalog.pg_roles WHERE rolname = ANY($1)", names)
	if err != nil {
		return nil, fmt.Errorf("list roles: %w", err)
	}
	roles, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list roles: %w", err)
	}
	return roles, nil
}

func (s *pgxSession) canActAs(ctx context.Context, role string) (bool, error) {
	var ok bool
	err := s.conn.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = $1)
		    AND pg_has_role(current_user, $1, 'SET') AND pg_has_role(current_user, $1, 'USAGE')`, role).Scan(&ok)
	if err != nil {
		return false, fmt.Errorf("check role membership: %w", err)
	}
	return ok, nil
}

func (s *pgxSession) otherSessions(ctx context.Context, database string) (int, error) {
	var n int
	if err := s.conn.QueryRow(ctx, "SELECT count(*)"+otherSessionsFilter, database).Scan(&n); err != nil {
		return 0, fmt.Errorf("count sessions: %w", err)
	}
	return n, nil
}

func (s *pgxSession) terminateOtherSessions(ctx context.Context, database string) (int, error) {
	var n int
	err := s.conn.QueryRow(ctx, "SELECT count(*) FILTER (WHERE pg_terminate_backend(a.pid))"+otherSessionsFilter, database).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("terminate sessions: %w", err)
	}
	return n, nil
}

func (s *pgxSession) cloneDatabase(ctx context.Context, name, source, owner string) error {
	if _, err := s.conn.Exec(ctx, "SET file_copy_method = clone"); err != nil {
		return fmt.Errorf("set file_copy_method: %w", err)
	}
	_, err := s.conn.Exec(ctx, fmt.Sprintf("CREATE DATABASE %s TEMPLATE %s STRATEGY FILE_COPY OWNER %s",
		ident(name), ident(source), ident(owner)))
	return err
}

func (s *pgxSession) commentDatabase(ctx context.Context, name, comment string) error {
	_, err := s.conn.Exec(ctx, fmt.Sprintf("COMMENT ON DATABASE %s IS %s", ident(name), literal(comment)))
	if err != nil {
		return fmt.Errorf("comment on database: %w", err)
	}
	return nil
}

func (s *pgxSession) dropDatabase(ctx context.Context, name string) error {
	if _, err := s.conn.Exec(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", ident(name))); err != nil {
		return fmt.Errorf("drop database: %w", err)
	}
	return nil
}

func (s *pgxSession) renameDatabase(ctx context.Context, from, to string) error {
	_, err := s.conn.Exec(ctx, fmt.Sprintf("ALTER DATABASE %s RENAME TO %s", ident(from), ident(to)))
	return err
}

func (s *pgxSession) clearComment(ctx context.Context, name string) error {
	if _, err := s.conn.Exec(ctx, fmt.Sprintf("COMMENT ON DATABASE %s IS NULL", ident(name))); err != nil {
		return fmt.Errorf("comment on database: %w", err)
	}
	return nil
}

func (s *pgxSession) currentLSN(ctx context.Context) (string, error) {
	var lsn string
	if err := s.conn.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&lsn); err != nil {
		return "", fmt.Errorf("read WAL position: %w", err)
	}
	return lsn, nil
}

func (s *pgxSession) replayedTo(ctx context.Context, lsn string) (bool, error) {
	var ok bool
	err := s.conn.QueryRow(ctx, "SELECT COALESCE(pg_last_wal_replay_lsn() >= $1::pg_lsn, false)", lsn).Scan(&ok)
	if err != nil {
		return false, fmt.Errorf("read replayed WAL position: %w", err)
	}
	return ok, nil
}

func (s *pgxSession) checkpoint(ctx context.Context) error {
	if _, err := s.conn.Exec(ctx, "CHECKPOINT"); err != nil {
		return fmt.Errorf("checkpoint: %w", err)
	}
	return nil
}

func (s *pgxSession) close(ctx context.Context) {
	_ = s.conn.Close(ctx)
}
