// Licensed under the Apache License, Version 2.0.

package chargewire

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/adbc-drivers/driverbase-go/driverbase"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/gizmodata/chargewire-adbc/go/v2/internal/protocol"
)

// defaultMaxAttempts is how often a request that is safe to repeat is sent.
const defaultMaxAttempts = 4

type databaseImpl struct {
	driverbase.DatabaseImplBase

	// host is the driver built on this one that opened the database, or nil.
	host *Host

	uri         string
	credentials protocol.Credentials
	tls         tlsOptions
	maxAttempts int
	// resumeTimeout is OptionResumeTimeout.
	resumeTimeout time.Duration
	// connectTimeout is OptionConnectTimeout.
	connectTimeout time.Duration
	reconnect      bool
	defaults       execOptions
	// attachSession is the session every connection attaches to
	// (OptionSessionID); "" creates one per connection.
	attachSession string
	// closeOnRelease is OptionSessionCloseOnRelease when it was set.
	closeOnRelease *bool
	// Browser sign-in (AuthTypeOAuthBrowser): the opener's command and how
	// long the person has.
	browserSignIn  bool
	browserCommand string
	browserTimeout time.Duration
	// reauthMu runs one browser sign-in again at a time
	// (signInThroughTheBrowserAgain).
	reauthMu sync.Mutex

	// Set by the first successful Open; the options above are fixed from
	// then on.
	mu        sync.Mutex
	client    *protocol.Client
	transport *http.Transport
	discovery *protocol.Discovery
}

type tlsOptions struct {
	skipVerify            bool
	rootCerts             string
	clientCert, clientKey string
	serverName            string
}

func newDatabase(ctx context.Context, driver *driverbase.DriverImplBase, host *Host, opts map[string]string) (*databaseImpl, error) {
	base, err := driverbase.NewDatabaseImplBase(ctx, driver, driverbase.TracingOptions{
		ExporterName:      opts[adbc.OptionKeyTelemetryTracesExporter],
		TracingFolderPath: opts[adbc.OptionKeyTelemetryTracesFolderPath],
	})
	if err != nil {
		return nil, err
	}
	// Each database learns its own server's vendor name and version.
	base.DriverInfo = cloneDriverInfo(driver.DriverInfo)
	db := &databaseImpl{DatabaseImplBase: base, host: host, maxAttempts: defaultMaxAttempts,
		resumeTimeout: protocol.DefaultResumeTimeout, connectTimeout: protocol.DefaultConnectTimeout, reconnect: true,
		defaults: defaultExecOptions()}
	for key, value := range host.CurrentOptions(opts) {
		if err := db.SetOption(ctx, key, value); err != nil {
			return nil, err
		}
	}
	// Contradicting credentials fail here already when the uri is known (and
	// otherwise at the first Open).
	if base, err := parseURI(db.uri); err == nil {
		if err := db.checkCredentials(base); err != nil {
			return nil, err
		}
	}
	return db, nil
}

func (d *databaseImpl) opened() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.client != nil
}

func (d *databaseImpl) SetOption(ctx context.Context, key, value string) error {
	key = d.host.CurrentOptionKey(key)
	switch key {
	case adbc.OptionKeyTelemetryTracesExporter, adbc.OptionKeyTelemetryTracesFolderPath:
		return nil // read when the database was created
	case adbc.OptionKeyTelemetryTraceParent:
		d.SetTraceParent(value)
		return nil
	}
	if handled, err := d.defaults.set(key, value); handled {
		return err
	}
	if key == optionProfile {
		return d.ErrorHelper.NotImplemented("option %q is not a driver option: connection profiles are resolved by "+
			"the ADBC driver manager, from its version 1.11.0 (Python: adbc-driver-manager>=1.11.0), which then "+
			"never passes the option on. Upgrade the driver manager, or give the URI and credentials directly", key)
	}
	if key == OptionAccessToken && d.opened() {
		return d.replaceAccessToken(value)
	}
	if key == OptionAccessTokenExpiresAt {
		return d.ErrorHelper.InvalidArgument("option %s is read-only", key)
	}
	if d.opened() {
		if !databaseOptionKeys[key] {
			// An option the driver doesn't know is NOT_IMPLEMENTED at any
			// time; "too late" would say it exists.
			return d.DatabaseImplBase.SetOption(ctx, key, value)
		}
		return d.ErrorHelper.InvalidState("option %s must be set before the first connection is opened", key)
	}
	switch key {
	case adbc.OptionKeyURI:
		if _, err := parseURI(value); err != nil {
			return d.ErrorHelper.InvalidArgument("%s", err)
		}
		d.uri = value
	case adbc.OptionKeyUsername:
		d.credentials.Username = value
	case adbc.OptionKeyPassword:
		d.credentials.Password = value
	case OptionAuthType:
		switch strings.ToLower(value) {
		case "", AuthTypePassword:
			d.credentials.ClientCertificate, d.browserSignIn = false, false
		case AuthTypeClientCertificate, authTypeMTLS:
			d.credentials.ClientCertificate, d.browserSignIn = true, false
		case AuthTypeOAuthBrowser:
			d.credentials.ClientCertificate, d.browserSignIn = false, true
		default:
			return invalidOption(key, value, `"password", "client_certificate" ("mtls") or "oauth_browser"`)
		}
	case OptionOAuthBrowser:
		d.browserCommand = value
	case OptionOAuthTimeoutSeconds:
		seconds, err := strconv.ParseFloat(value, 64)
		if err != nil || seconds <= 0 {
			return invalidOption(key, value, "a number of seconds above 0")
		}
		d.browserTimeout = time.Duration(seconds * float64(time.Second))
	case OptionAccessToken:
		d.credentials.AccessToken = value
	case OptionSubjectToken:
		d.credentials.SubjectToken = value
	case OptionTLSSkipVerify:
		b, err := parseBool(key, value)
		if err != nil {
			return err
		}
		d.tls.skipVerify = b
	case OptionTLSRootCerts:
		d.tls.rootCerts = value
	case OptionTLSClientCert:
		d.tls.clientCert = value
	case OptionTLSClientKey:
		d.tls.clientKey = value
	case OptionTLSServerName:
		d.tls.serverName = value
	case OptionRetryMaxAttempts:
		n, err := strconv.Atoi(value)
		if err != nil || n < 1 {
			return invalidOption(key, value, "a whole number, 1 or more")
		}
		d.maxAttempts = n
	case OptionResumeTimeout:
		timeout, err := parseResumeTimeout(value)
		if err != nil {
			return err
		}
		d.resumeTimeout = timeout
	case OptionConnectTimeout:
		timeout, err := parseConnectTimeout(value)
		if err != nil {
			return err
		}
		d.connectTimeout = timeout
	case OptionSessionReconnect:
		b, err := parseBool(key, value)
		if err != nil {
			return err
		}
		d.reconnect = b
	case OptionSessionID:
		d.attachSession = value
	case OptionSessionCloseOnRelease:
		if value == "" {
			d.closeOnRelease = nil
			return nil
		}
		b, err := parseBool(key, value)
		if err != nil {
			return err
		}
		d.closeOnRelease = &b
	default:
		return d.DatabaseImplBase.SetOption(ctx, key, value)
	}
	return nil
}

// optionProfile names an ADBC connection profile. The driver manager resolves
// it (from 1.11.0) into the profile's options and doesn't pass it on, so the
// driver sees it only from an older driver manager, or from a program that
// sets it on the driver directly.
const optionProfile = "profile"

// databaseOptionKeys are the options SetOption takes until the first
// connection opens (its switch below the opened check): once one has, they
// are INVALID_STATE, and every other key is NOT_IMPLEMENTED.
var databaseOptionKeys = map[string]bool{
	adbc.OptionKeyURI: true, adbc.OptionKeyUsername: true, adbc.OptionKeyPassword: true,
	OptionAuthType: true, OptionOAuthBrowser: true, OptionOAuthTimeoutSeconds: true,
	OptionAccessToken: true, OptionSubjectToken: true,
	OptionTLSSkipVerify: true, OptionTLSRootCerts: true, OptionTLSClientCert: true, OptionTLSClientKey: true,
	OptionTLSServerName: true, OptionRetryMaxAttempts: true, OptionResumeTimeout: true, OptionConnectTimeout: true,
	OptionSessionReconnect: true, OptionSessionID: true, OptionSessionCloseOnRelease: true,
}

func (d *databaseImpl) GetOption(ctx context.Context, key string) (string, error) {
	key = d.host.CurrentOptionKey(key)
	if value, ok := d.defaults.get(key); ok {
		return value, nil
	}
	switch key {
	case adbc.OptionKeyURI:
		return d.uri, nil
	case adbc.OptionKeyUsername:
		return d.credentials.Username, nil
	case OptionAuthType:
		switch {
		case d.credentials.ClientCertificate:
			return AuthTypeClientCertificate, nil
		case d.browserSignIn:
			return AuthTypeOAuthBrowser, nil
		}
		return AuthTypePassword, nil
	case OptionOAuthBrowser:
		return d.browserCommand, nil
	case OptionOAuthTimeoutSeconds:
		return strconv.FormatFloat(d.timeoutOrDefault().Seconds(), 'f', -1, 64), nil
	case OptionTLSSkipVerify:
		return strconv.FormatBool(d.tls.skipVerify), nil
	case OptionTLSServerName:
		return d.tls.serverName, nil
	case OptionRetryMaxAttempts:
		return strconv.Itoa(d.maxAttempts), nil
	case OptionResumeTimeout:
		return strconv.FormatFloat(d.resumeTimeout.Seconds(), 'f', -1, 64), nil
	case OptionConnectTimeout:
		return strconv.FormatFloat(d.connectTimeout.Seconds(), 'f', -1, 64), nil
	case OptionSessionReconnect:
		return strconv.FormatBool(d.reconnect), nil
	case OptionSessionID:
		return d.attachSession, nil
	case OptionAccessToken, OptionAccessTokenExpiresAt:
		d.mu.Lock()
		client := d.client
		d.mu.Unlock()
		if client == nil {
			return tokenOption(key, d.credentials.AccessToken, protocol.TokenExpiry(d.credentials.AccessToken)), nil
		}
		return currentTokenOption(ctx, client, key)
	case OptionSessionCloseOnRelease:
		if d.closeOnRelease != nil {
			return strconv.FormatBool(*d.closeOnRelease), nil
		}
	case adbc.OptionKeyTelemetryTraceParent:
		return d.GetTraceParent(), nil
	}
	// Other secrets (password, subject token, keys) are write-only.
	return d.DatabaseImplBase.GetOption(ctx, key)
}

// Open creates a session on the server. The first Open also discovers the
// server and signs in; later ones share that client and its token. When the
// server is stopped (a stand-in answers discovery for it with state stopped
// and starts it when someone signs in, §3.1), Open sends nothing more: the
// connection signs in and opens its session at its first request that does
// work, so that a connection opened for nothing (a pool's refill) doesn't
// start the server. Every later Open reads discovery again (one GET, which
// never wakes a server) and decides from that answer, since the server may
// have stopped or started since the database's first connection.
func (d *databaseImpl) Open(ctx context.Context) (cnxn adbc.ConnectionWithContext, err error) {
	ctx, span := d.StartSpan(ctx, "Database.Open")
	defer driverbase.EndSpanWithError(span, &err)
	readOnly, _ := ctx.Value(readOnlyKey{}).(bool)
	var sessionOptions map[string]any
	if readOnly {
		sessionOptions = map[string]any{"read_only": true}
	}

	client, discovery, fresh, err := d.connect(ctx)
	if err != nil {
		return nil, err
	}
	if d.attachSession != "" {
		session, err := client.AttachSession(ctx, d.attachSession)
		if err != nil {
			op := "attaching to session " + d.attachSession
			if protocol.HasCode(err, protocol.CodeSessionNotFound) {
				op += " (the server doesn't have it for this user: it ended or idled out, it belongs to " +
					"another user, or it lives on another server instance)"
			}
			return nil, wrapError(err, op)
		}
		if readOnly {
			if err := session.SetOptions(ctx, sessionOptions); err != nil {
				session.Detach()
				return nil, wrapError(err, "making the attached session read-only")
			}
		}
		return newConnection(d, client, discovery, session, d.closeOnReleaseOr(false)), nil
	}
	// The first Open's discovery is current; a later one's is from before
	// the server may have stopped (a pool's refill after an idle stop) or
	// started.
	lazy := discovery.Stopped()
	if !fresh {
		if lazy, err = client.ServerStopped(ctx); err != nil {
			return nil, serverError(err, client, "reading the server's state", "at")
		}
	}
	if lazy {
		reauth := reauthenticate(ctx)
		if reauth == nil && d.browserSignIn {
			// The database's own browser sign-in: run it again, once, when the
			// first request finds the token from before a stop revoked.
			reauth = d.signInThroughTheBrowserAgain
		}
		session := client.NewLazySession(sessionOptions, d.reconnect, newSessionHook(ctx), reauth)
		return newConnection(d, client, discovery, session, d.closeOnReleaseOr(true)), nil
	}
	session, err := client.OpenSessionWithHook(ctx, sessionOptions, d.reconnect, newSessionHook(ctx))
	if err != nil {
		return nil, serverError(err, client, "opening a session", "on")
	}
	return newConnection(d, client, discovery, session, d.closeOnReleaseOr(true)), nil
}

// currentTokenOption reads OptionAccessToken or OptionAccessTokenExpiresAt
// from an open database's client.
func currentTokenOption(ctx context.Context, client *protocol.Client, key string) (string, error) {
	token, expiresAt, err := client.CurrentToken(ctx)
	if err != nil {
		return "", wrapError(err, "renewing the access token")
	}
	return tokenOption(key, token, expiresAt), nil
}

// tokenOption is the value of OptionAccessToken or OptionAccessTokenExpiresAt.
func tokenOption(key, token string, expiresAt time.Time) string {
	if key == OptionAccessToken {
		return token
	}
	if expiresAt.IsZero() {
		return ""
	}
	return expiresAt.UTC().Format(time.RFC3339)
}

// closeOnReleaseOr is OptionSessionCloseOnRelease, or def when it is unset.
func (d *databaseImpl) closeOnReleaseOr(def bool) bool {
	if d.closeOnRelease != nil {
		return *d.closeOnRelease
	}
	return def
}

// connect returns the database's client and its discovery document,
// discovering the server and signing in first (fresh) when this is the first
// connection.
func (d *databaseImpl) connect(ctx context.Context) (*protocol.Client, *protocol.Discovery, bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.client != nil {
		return d.client, d.discovery, false, nil
	}
	base, err := parseURI(d.uri)
	if err != nil {
		return nil, nil, false, d.ErrorHelper.InvalidArgument("%s", err)
	}
	if err := d.checkCredentials(base); err != nil {
		return nil, nil, false, err
	}
	transport, err := d.newTransport(base)
	if err != nil {
		return nil, nil, false, err
	}
	client := protocol.NewClient(protocol.Config{
		BaseURL:        base,
		HTTPClient:     &http.Client{Transport: transport},
		Credentials:    d.credentials,
		MaxAttempts:    d.maxAttempts,
		ResumeTimeout:  d.resumeTimeout,
		ConnectTimeout: d.connectTimeout,
		Explain:        (&connectAdvice{host: d.host, rawURI: d.uri, tls: d.tls, proxy: transport.Proxy}).explain,
		UserAgent:      userAgent(),
		Logger:         d.Logger,
		Fallback:       fallbackFor(base),
	})
	discovery, err := client.Discover(ctx)
	if err != nil {
		transport.CloseIdleConnections()
		return nil, nil, false, connectError(err, client)
	}
	if d.credentials.ClientCertificate && !discovery.Has(protocol.CapabilityMTLSIdentity) {
		transport.CloseIdleConnections()
		return nil, nil, false, d.ErrorHelper.Unauthenticated("signing in to %s: the server does not offer client certificate sign-in (capability %s): it needs TLS with client CAs and must list the %s grant (it offers %v)",
			protocol.ServerName(base), protocol.CapabilityMTLSIdentity, protocol.GrantClientCertificate, discovery.Auth.GrantTypes)
	}
	if d.browserSignIn {
		signedIn, err := runBrowserSignIn(ctx, client, discovery, openBrowser(d.browserCommand), d.browserTimeout)
		if err != nil {
			transport.CloseIdleConnections()
			return nil, nil, false, err
		}
		client.UseAccessTokenUntil(signedIn.AccessToken, signedIn.ExpiresIn)
	} else {
		if grant := d.grantType(); grant != "" && !discovery.SupportsGrant(grant) {
			transport.CloseIdleConnections()
			return nil, nil, false, d.ErrorHelper.Unauthenticated("signing in to %s: the server does not accept the %s grant (it offers %v)",
				protocol.ServerName(base), grant, discovery.Auth.GrantTypes)
		}
		// A stopped server starts when someone signs in: sign in at the
		// first request that does work instead (Open).
		if !discovery.Stopped() {
			if err := client.Authenticate(ctx); err != nil {
				transport.CloseIdleConnections()
				return nil, nil, false, serverError(err, client, "signing in", "to")
			}
		}
	}
	d.DriverInfo.MustRegister(map[adbc.InfoCode]any{
		adbc.InfoVendorName:    discovery.Server.Name,
		adbc.InfoVendorVersion: discovery.Server.Version,
	})
	d.client, d.transport, d.discovery = client, transport, discovery
	return client, discovery, true, nil
}

// parseResumeTimeout reads OptionResumeTimeout.
func parseResumeTimeout(value string) (time.Duration, error) {
	return parseSeconds(OptionResumeTimeout, value, "don't wait for a resuming server")
}

// parseConnectTimeout reads OptionConnectTimeout.
func parseConnectTimeout(value string) (time.Duration, error) {
	return parseSeconds(OptionConnectTimeout, value, "no limit")
}

// parseSeconds reads an option's seconds, 0 or more.
func parseSeconds(key, value, zero string) (time.Duration, error) {
	seconds, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil || seconds < 0 || math.IsInf(seconds, 0) || math.IsNaN(seconds) || seconds > maxTimeoutSeconds {
		return 0, invalidOption(key, value, "a number of seconds, 0 or more (0: "+zero+")")
	}
	timeout := time.Duration(seconds * float64(time.Second))
	if seconds > 0 {
		timeout = max(timeout, 1) // 0 would mean something else
	}
	return timeout, nil
}

// maxTimeoutSeconds keeps a timeout within a time.Duration (a year is far more
// than any of them).
const maxTimeoutSeconds = 365 * 24 * 3600

// signInThroughTheBrowserAgain runs the database's browser sign-in again for a
// connection opened while the server was stopped whose first request found
// refused, the database's token, revoked (a person stopped the server, which
// ended the tokens issued until then). The identity provider usually signs
// the person in again at once (single sign-on). When another connection
// already replaced the token, that one is used, so connections that find the
// token revoked together share one sign-in.
func (d *databaseImpl) signInThroughTheBrowserAgain(ctx context.Context, refused string) error {
	d.reauthMu.Lock()
	defer d.reauthMu.Unlock()
	d.mu.Lock()
	client, discovery := d.client, d.discovery
	d.mu.Unlock()
	if client.Token() != refused {
		return nil
	}
	signedIn, err := runBrowserSignIn(ctx, client, discovery, openBrowser(d.browserCommand), d.browserTimeout)
	if err != nil {
		return err
	}
	client.ReplaceAccessTokenUntil(signedIn.AccessToken, signedIn.ExpiresIn)
	return nil
}

// replaceAccessToken gives an open database a new access token, when it signs
// in with one (OptionAccessToken, or a browser sign-in): its connections send
// it from their next request on, and Open uses it.
func (d *databaseImpl) replaceAccessToken(token string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.credentials.AccessToken == "" && !d.browserSignIn {
		return d.ErrorHelper.InvalidState("%s can be replaced only on a database that signs in with an access token "+
			"or through the browser; this one signs in another way", OptionAccessToken)
	}
	if token == "" {
		return d.ErrorHelper.InvalidArgument("%s cannot be empty", OptionAccessToken)
	}
	d.credentials.AccessToken = token
	d.client.ReplaceAccessToken(token)
	return nil
}

func (d *databaseImpl) timeoutOrDefault() time.Duration {
	if d.browserTimeout > 0 {
		return d.browserTimeout
	}
	return DefaultBrowserSignInTimeout
}

// openBrowser is the opener a database with OptionOAuthBrowser = command
// uses. Tests replace it.
var openBrowser = SystemBrowser

// grantType is the token grant the credentials use, or "" for a token issued
// elsewhere.
func (d *databaseImpl) grantType() string {
	switch {
	case d.credentials.AccessToken != "":
		return ""
	case d.credentials.ClientCertificate:
		return protocol.GrantClientCertificate
	case d.credentials.SubjectToken != "":
		return protocol.GrantTokenExchange
	}
	return protocol.GrantPassword
}

// checkCredentials refuses credentials that contradict each other: a
// certificate sign-in takes no password or token, and needs a client
// certificate over TLS.
func (d *databaseImpl) checkCredentials(base *url.URL) error {
	c := d.credentials
	if d.browserSignIn {
		var given []string
		for _, credential := range []struct {
			name, value string
		}{{adbc.OptionKeyUsername, c.Username}, {adbc.OptionKeyPassword, c.Password},
			{d.host.spelling(OptionSubjectToken), c.SubjectToken}, {d.host.spelling(OptionAccessToken), c.AccessToken}} {
			if credential.value != "" {
				given = append(given, credential.name)
			}
		}
		if len(given) > 0 {
			return d.ErrorHelper.InvalidArgument("%s=%s signs in through the browser; do not also set %s",
				OptionAuthType, AuthTypeOAuthBrowser, strings.Join(given, ", "))
		}
		return nil
	}
	if !d.credentials.ClientCertificate {
		return nil
	}
	var given []string
	for _, credential := range []struct {
		name, value string
	}{{adbc.OptionKeyUsername, c.Username}, {adbc.OptionKeyPassword, c.Password},
		{d.host.spelling(OptionSubjectToken), c.SubjectToken}, {d.host.spelling(OptionAccessToken), c.AccessToken}} {
		if credential.value != "" {
			given = append(given, credential.name)
		}
	}
	if len(given) > 0 {
		return d.ErrorHelper.InvalidArgument("%s=%s signs in with the client certificate alone; do not also set %s",
			OptionAuthType, AuthTypeClientCertificate, strings.Join(given, ", "))
	}
	if d.tls.clientCert == "" || d.tls.clientKey == "" {
		return d.ErrorHelper.InvalidArgument("%s=%s needs a client certificate: set %s and %s",
			OptionAuthType, AuthTypeClientCertificate, d.host.spelling(OptionTLSClientCert), d.host.spelling(OptionTLSClientKey))
	}
	if base.Scheme != "https" {
		return d.ErrorHelper.InvalidArgument("%s=%s needs TLS, but the uri is plain HTTP",
			OptionAuthType, AuthTypeClientCertificate)
	}
	return nil
}

func (d *databaseImpl) newTransport(base *url.URL) (*http.Transport, error) {
	transport, err := transportFor(base, d.tls, d.connectTimeout, d.maxAttempts, d.host)
	if err != nil {
		return nil, d.ErrorHelper.InvalidArgument("%s", err)
	}
	return transport, nil
}

// transportFor is the HTTP transport for a server at base with these TLS
// options, OptionConnectTimeout and OptionRetryMaxAttempts.
func transportFor(base *url.URL, options tlsOptions, connectTimeout time.Duration, maxAttempts int, host *Host) (*http.Transport, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		dialer := net.Dialer{Timeout: protocol.DialTimeout(ctx), KeepAlive: 30 * time.Second}
		return dialer.DialContext(ctx, network, address)
	}
	transport.TLSHandshakeTimeout = protocol.TLSHandshakeTimeout(connectTimeout, maxAttempts)
	transport.OnProxyConnectResponse = func(_ context.Context, _ *url.URL, _ *http.Request, answer *http.Response) error {
		if answer.StatusCode != http.StatusOK {
			return &protocol.ProxyRefusal{Status: answer.StatusCode}
		}
		return nil
	}
	// A split result is read over one connection per partition (§6.10).
	transport.MaxIdleConnsPerHost = maxResultPartitions
	if base.Scheme == "http" {
		if options != (tlsOptions{}) {
			return nil, errors.New("TLS options were given, but the uri is plain HTTP")
		}
		return transport, nil
	}
	config, err := options.config(host)
	if err != nil {
		return nil, err
	}
	transport.TLSClientConfig = config
	return transport, nil
}

// config builds the TLS configuration. Certificates are verified unless
// skip_verify is set explicitly. Errors name options as host spells them, and
// never repeat a value: it may be a private key.
func (o tlsOptions) config(host *Host) (*tls.Config, error) {
	config := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: o.serverName}
	if o.skipVerify {
		config.InsecureSkipVerify = true
	}
	if o.rootCerts != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(o.rootCerts)) {
			return nil, fmt.Errorf("%s holds no PEM certificate%s", host.spelling(OptionTLSRootCerts), pemText)
		}
		config.RootCAs = pool
	}
	if (o.clientCert == "") != (o.clientKey == "") {
		return nil, fmt.Errorf("%s and %s go together", host.spelling(OptionTLSClientCert), host.spelling(OptionTLSClientKey))
	}
	if o.clientCert != "" {
		if !hasPEM(o.clientCert, "CERTIFICATE") {
			return nil, fmt.Errorf("client certificate: %s holds no PEM certificate%s", host.spelling(OptionTLSClientCert), pemText)
		}
		if !hasPEM(o.clientKey, "PRIVATE KEY") {
			return nil, fmt.Errorf("client certificate: %s holds no PEM private key%s", host.spelling(OptionTLSClientKey), pemText)
		}
		pair, err := tls.X509KeyPair([]byte(o.clientCert), []byte(o.clientKey))
		if err != nil {
			return nil, fmt.Errorf("client certificate: %s and %s cannot be used: %w",
				host.spelling(OptionTLSClientCert), host.spelling(OptionTLSClientKey), err)
		}
		config.Certificates = []tls.Certificate{pair}
	}
	return config, nil
}

// pemText is what a PEM option takes, for an error about one that holds none.
const pemText = " (it takes the PEM text, -----BEGIN ..., not a file's path)"

// hasPEM reports whether text has a PEM block of a type ending in kind.
func hasPEM(text, kind string) bool {
	for block, rest := pem.Decode([]byte(text)); block != nil; block, rest = pem.Decode(rest) {
		if strings.HasSuffix(block.Type, kind) {
			return true
		}
	}
	return false
}

func (d *databaseImpl) Close(ctx context.Context) error {
	d.mu.Lock()
	client, transport := d.client, d.transport
	d.mu.Unlock()
	if client != nil {
		client.Close(ctx)
	}
	if transport != nil {
		transport.CloseIdleConnections()
	}
	return nil
}
