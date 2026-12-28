// Licensed under the Apache License, Version 2.0.

package chargewire

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/gizmodata/chargewire-adbc/go/v2/internal/protocol"
)

const connectTestPassword = "s3cret-never-shown"

// slowRunner is far more than any of these failures takes, and less than
// waiting for an answer that never comes.
const slowRunner = 60 * time.Second

// failToConnect opens a connection that must fail, and returns the message.
// Whatever failed, the message shows no secret and nothing a dialog can't show.
func failToConnect(t *testing.T, want adbc.Status, options map[string]string) string {
	t.Helper()
	all := map[string]string{adbc.OptionKeyUsername: "u", adbc.OptionKeyPassword: connectTestPassword, OptionRetryMaxAttempts: "1"}
	for key, value := range options {
		all[key] = value
	}
	ctx, cancel := context.WithTimeout(context.Background(), slowRunner)
	defer cancel()
	db, err := NewDriver(nil).NewDatabaseWithContext(ctx, all)
	if err == nil {
		defer db.Close(context.Background())
		var cnxn adbc.ConnectionWithContext
		if cnxn, err = db.Open(ctx); err == nil {
			_ = cnxn.Close(context.Background())
			t.Fatal("the connection opened")
		}
	}
	if ctx.Err() != nil {
		t.Fatalf("still connecting after %s: %v", slowRunner, err)
	}
	if got := adbcStatus(err); got != want {
		t.Errorf("status %v, want %v: %v", got, want, err)
	}
	message := err.Error()
	for _, secret := range []string{connectTestPassword, "PRIVATE KEY-----", "<html", "%!"} {
		if strings.Contains(message, secret) {
			t.Errorf("the message shows %q: %s", secret, message)
		}
	}
	if strings.ContainsFunc(message, func(r rune) bool { return !unicode.IsPrint(r) }) {
		t.Errorf("unprintable characters in %q", message)
	}
	return message
}

func assertSays(t *testing.T, message string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if !strings.Contains(message, part) {
			t.Errorf("message %q\nwant it to say %q", message, part)
		}
	}
}

func assertNotSays(t *testing.T, message string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if strings.Contains(message, part) {
			t.Errorf("message %q\nwant it not to say %q", message, part)
		}
	}
}

// listen serves each connection with handle, and returns the address.
func listen(t *testing.T, handle func(net.Conn)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				handle(conn)
			}()
		}
	}()
	return listener.Addr().String()
}

// silent accepts connections, reads what comes, and never answers.
func silent(t *testing.T) string {
	return listen(t, func(conn net.Conn) { _, _ = io.Copy(io.Discard, conn) })
}

// afterFirstRead answers the first bytes with answer and hangs up.
func afterFirstRead(t *testing.T, answer string) string {
	return listen(t, func(conn net.Conn) {
		_, _ = conn.Read(make([]byte, 4096))
		_, _ = io.WriteString(conn, answer)
	})
}

// answering is a web server that gives every request to handler.
func answering(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server.Listener.Addr().String()
}

func TestConnectNothingListens(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	for uri, server := range map[string]string{"chargewire://" + addr: "https://" + addr, "chargewire://" + addr + "?tls=false": "http://" + addr} {
		message := failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: uri})
		assertSays(t, message, "[chargewire] Cannot connect to "+server+": nothing accepted the connection. Check that the server is "+
			"running, and that the host and port are right. [dial tcp ")
	}
}

func TestConnectUnknownHost(t *testing.T) {
	message := failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: "chargewire://no-such-host.invalid:31337"})
	assertSays(t, message, "Cannot connect to https://no-such-host.invalid:31337: ", "the host name no-such-host.invalid")
}

// A server that accepts and never answers: at the TLS handshake, at discovery
// (the first request, which nobody asked for), and in the middle of its answer.
func TestConnectTimeoutEndsAWaitForTheServer(t *testing.T) {
	addr := silent(t)
	half := listen(t, func(conn net.Conn) {
		_, _ = conn.Read(make([]byte, 4096))
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 500\r\n\r\n{\"protocol\"")
		_, _ = io.Copy(io.Discard, conn)
	})
	for _, tc := range []struct {
		uri    string
		status adbc.Status
		says   string
	}{
		{"chargewire://" + addr, adbc.StatusIO, "Timed out connecting to https://" + addr + ": it accepted the connection and did not answer the TLS handshake."},
		{"chargewire://" + addr + "?tls=false", adbc.StatusTimeout, "Timed out connecting to http://" + addr + ": the server did not answer an unencrypted " +
			"request. If it uses TLS, remove ?tls=false from the URI; otherwise check the host and port."},
		{"chargewire://" + half + "?tls=false", adbc.StatusTimeout, "Timed out waiting for the server's response from http://" + half + "."},
	} {
		start := time.Now()
		message := failToConnect(t, tc.status, map[string]string{adbc.OptionKeyURI: tc.uri, OptionConnectTimeout: "0.5"})
		assertSays(t, message, tc.says, OptionConnectTimeout+" sets how long the driver waits.")
		if strings.Contains(tc.uri, half) { // part of an answer came: it does talk without TLS
			assertNotSays(t, message, "unencrypted")
		}
		if waited := time.Since(start); waited < 400*time.Millisecond {
			t.Errorf("%s: gave up after %s", tc.uri, waited)
		}
	}
}

// The wait also ends when the sign-in, or opening the session, gets no answer.
func TestConnectTimeoutCoversSignInAndSession(t *testing.T) {
	saved := protocol.SignInLimit
	protocol.SignInLimit = 0
	t.Cleanup(func() { protocol.SignInLimit = saved })
	for _, path := range []string{"/chargewire/v1/auth/token", "/chargewire/v1/sessions"} {
		f := newFakeChargewire(t)
		next := f.server.Config.Handler
		over := make(chan struct{}) // the driver waits on for a session's id
		addr := answering(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == path {
				_, _ = io.Copy(io.Discard, r.Body)
				<-over
				return
			}
			next.ServeHTTP(w, r)
		})
		message := failToConnect(t, adbc.StatusTimeout, map[string]string{adbc.OptionKeyURI: "http://" + addr, OptionConnectTimeout: "1"})
		assertSays(t, message, "Timed out waiting for the server's response from http://"+addr+". "+OptionConnectTimeout+" sets how long the driver waits")
		close(over)
	}
}

// With 0 there is no limit but the caller's own, which works as ever.
func TestConnectTimeoutZeroAndTheCallersDeadline(t *testing.T) {
	addr := silent(t)
	for _, value := range []string{"0", "30"} {
		db, err := NewDriver(nil).NewDatabaseWithContext(context.Background(), map[string]string{
			adbc.OptionKeyURI: "chargewire://" + addr + "?tls=false", OptionConnectTimeout: value,
			adbc.OptionKeyUsername: "u", adbc.OptionKeyPassword: "p"})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
		_, err = db.Open(ctx)
		cancel()
		if adbcStatus(err) != adbc.StatusTimeout || !strings.Contains(err.Error(), "context deadline exceeded") {
			t.Errorf("%s: %v", value, err)
		}
		ctx, cancel = context.WithCancel(context.Background())
		time.AfterFunc(200*time.Millisecond, cancel)
		if _, err = db.Open(ctx); adbcStatus(err) != adbc.StatusCancelled {
			t.Errorf("%s: cancelled: %v", value, err)
		}
		_ = db.Close(context.Background())
	}
}

func TestConnectTimeoutOption(t *testing.T) {
	ctx := context.Background()
	for _, bad := range []string{"-1", "soon", "NaN", "+Inf", "1e30", ""} {
		_, err := NewDriver(nil).NewDatabaseWithContext(ctx, map[string]string{OptionConnectTimeout: bad})
		if adbcStatus(err) != adbc.StatusInvalidArgument || !strings.Contains(err.Error(), OptionConnectTimeout) {
			t.Errorf("%q: error %v", bad, err)
		}
	}
	for value, want := range map[string]string{"unset": "30", "0": "0", "2.5": "2.5"} {
		options := map[string]string{OptionConnectTimeout: value}
		if value == "unset" {
			options = nil
		}
		db, err := NewDriver(nil).NewDatabaseWithContext(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := db.(adbc.GetSetOptionsWithContext).GetOption(ctx, OptionConnectTimeout); got != want {
			t.Errorf("%q reads back as %q, want %q", value, got, want)
		}
	}
}

// What the connect timeout must not cut short, each taking several times as
// long: a statement, a server that is resuming, a person at the sign-in page.
// (A held sign-in: TestFakeHeldSignInSucceeds.)
func TestConnectTimeoutLeavesLongWaitsAlone(t *testing.T) {
	saved := protocol.SignInLimit
	protocol.SignInLimit = 0
	t.Cleanup(func() { protocol.SignInLimit = saved })
	const timeout, longer = "1.5", 4 * time.Second

	t.Run("statement", func(t *testing.T) {
		f := newFakeChargewire(t)
		cnxn, err := openFakeDatabase(t, f, map[string]string{OptionConnectTimeout: timeout,
			OptionRetryMaxAttempts: "1"}).Open(context.Background()) // a repeat would hide a statement cut short
		if err != nil {
			t.Fatal(err)
		}
		defer cnxn.Close(context.Background())
		f.setSubmit(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(longer)
			f.submit.Store(nil)
			w.Header().Set("Chargewire-Statement-Id", "q1")
			f.stream(w, 0, 0)
		})
		start := time.Now()
		if values, err := f.query(t, cnxn); err != nil || len(values) != f.batches*10 || time.Since(start) < longer {
			t.Fatalf("%d values, %v, after %s", len(values), err, time.Since(start))
		}
	})
	t.Run("resuming", func(t *testing.T) {
		f := newFakeChargewire(t)
		resuming, calls := resumingFor(4) // a second apart
		f.setToken(resuming)
		start := time.Now()
		cnxn, err := openFakeDatabase(t, f, map[string]string{OptionConnectTimeout: timeout}).Open(context.Background())
		if err != nil {
			t.Fatalf("after %s: %v", time.Since(start), err)
		}
		_ = cnxn.Close(context.Background())
		if calls.Load() != 5 || time.Since(start) < longer {
			t.Fatalf("%d sign-ins in %s", calls.Load(), time.Since(start))
		}
	})
	t.Run("browser sign-in", func(t *testing.T) {
		fastBrowser(t)
		browserPollInterval = func(*protocol.BrowserFlow) time.Duration { return time.Second }
		f := newFakeBrowserServer(t, true, pending, pending, pending, pending, complete)
		start := time.Now()
		if _, _, err := openWith(t, browserOptions(f, OptionConnectTimeout, timeout)); err != nil {
			t.Fatalf("after %s: %v", time.Since(start), err)
		}
		if time.Since(start) < longer {
			t.Fatalf("took %s, too short to prove anything", time.Since(start))
		}
	})
}

// BrowserSignIn, which has its own client, waits and explains as Open does.
func TestBrowserSignInConnectErrors(t *testing.T) {
	addr := silent(t)
	ctx, cancel := context.WithTimeout(context.Background(), slowRunner)
	defer cancel()
	_, err := BrowserSignIn(ctx, map[string]string{adbc.OptionKeyURI: "chargewire://" + addr + "?tls=false",
		OptionConnectTimeout: "0.5"}, nil, 0)
	if adbcStatus(err) != adbc.StatusTimeout {
		t.Fatalf("error %v", err)
	}
	assertSays(t, err.Error(), "Timed out connecting to http://"+addr+": the server did not answer an unencrypted request.")
}

// An unencrypted request to a TLS server: a hang-up, and an HTTP answer that
// says so (Go, nginx). An alert (OpenSSL, BoringSSL): TestConnectPlainToTLSAlert.
func TestConnectPlainToTLSServer(t *testing.T) {
	addr := afterFirstRead(t, "")
	message := failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: "chargewire://" + addr + "?tls=false"})
	assertSays(t, message, "Connection to http://"+addr+" failed: the server did not answer an unencrypted request. If it uses "+
		"TLS, remove ?tls=false from the URI; otherwise check the host and port.")
	message = failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: "http://" + addr})
	assertSays(t, message, "If it uses TLS, use an https:// URI instead of http://;")

	tlsServer := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(tlsServer.Close)
	addr = tlsServer.Listener.Addr().String()
	message = failToConnect(t, adbc.StatusInvalidArgument, map[string]string{adbc.OptionKeyURI: "chargewire://" + addr + "?tls=false"})
	assertSays(t, message, "Connection to http://"+addr+" failed: the server uses TLS, and the connection is unencrypted. To use TLS, "+
		"remove ?tls=false from the URI", "client_http_error")
}

// TLS to something that hangs up on the handshake (the plain HTTP answer is
// TestPlainHTTPServerGetsAHintAndNoCredentials), or answers other bytes.
func TestConnectTLSToServerWithoutTLS(t *testing.T) {
	addr := afterFirstRead(t, "")
	message := failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: "chargewire://" + addr})
	assertSays(t, message, "Connection to https://"+addr+" failed: ", "if the server is meant to run without TLS, add ?tls=false to the "+
		"URI (the password is then sent unencrypted)")
	addr = afterFirstRead(t, "\x05\x00\x00\x00\x0a8.0.35\x00\x08")
	message = failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: "chargewire://" + addr})
	assertSays(t, message, "TLS failure with https://"+addr+": the server's answer is not TLS. Check the host and port.")
}

func TestConnectAnotherWebServer(t *testing.T) {
	page := func(status int, contentType, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", contentType)
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}
	}
	for name, tc := range map[string]struct {
		handler http.HandlerFunc
		status  adbc.Status
	}{
		"a page":       {page(200, "text/html", "<html><body>Welcome</body></html>"), adbc.StatusIO},
		"JSON list":    {page(200, "application/json", "[1]"), adbc.StatusIO},
		"an error":     {page(403, "text/html", "<html>no\x1b[31m</html>"), adbc.StatusUnauthorized},
		"plain error":  {page(500, "text/plain", "oh\x1b[31m no"), adbc.StatusInternal},
		"proxy's page": {page(502, "text/html", "<html>Bad gateway</html>"), adbc.StatusIO},
	} {
		t.Run(name, func(t *testing.T) {
			addr := answering(t, tc.handler)
			message := failToConnect(t, tc.status, map[string]string{adbc.OptionKeyURI: "http://" + addr})
			assertSays(t, message, "http://"+addr+"/chargewire answered, but not as a Chargewire server does. Check the host and port")
		})
	}
	// JSON of another kind keeps its own message, and says what to check.
	addr := answering(t, page(200, "application/json", `{"hello": "world"}`))
	message := failToConnect(t, adbc.StatusInternal, map[string]string{adbc.OptionKeyURI: "http://" + addr})
	assertSays(t, message, "http://"+addr, "does not describe a Chargewire server", "Check the host and port")
}

// certificate is a self-signed server certificate, and the PEM to trust it by.
func certificate(t *testing.T, name string, from, to time.Time) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name}, DNSNames: []string{name},
		NotBefore: from, NotAfter: to, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign}
	if name == "127.0.0.1" {
		template.DNSNames, template.IPAddresses = nil, []net.IP{net.IPv4(127, 0, 0, 1)}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key},
		string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func TestConnectCertificateProblems(t *testing.T) {
	now := time.Now()
	hour := time.Hour
	good, goodPEM := certificate(t, "127.0.0.1", now.Add(-hour), now.Add(hour))
	expired, expiredPEM := certificate(t, "127.0.0.1", now.Add(-2*hour), now.Add(-hour))
	early, earlyPEM := certificate(t, "127.0.0.1", now.Add(hour), now.Add(2*hour))
	other, otherPEM := certificate(t, "db.example", now.Add(-hour), now.Add(hour))
	for name, tc := range map[string]struct {
		server  tls.Certificate
		options map[string]string
		says    string
	}{
		"untrusted": {good, nil, "is not trusted. If the server uses a private CA or a self-signed certificate that you trust, set " +
			"chargewire.tls.root_certs to the CA certificate that signed it"},
		"another CA": {good, map[string]string{OptionTLSRootCerts: otherPEM},
			"is not trusted: chargewire.tls.root_certs does not have the CA certificate that signed it"},
		"expired":       {expired, map[string]string{OptionTLSRootCerts: expiredPEM}, "has expired. Renew it on the server."},
		"not valid yet": {early, map[string]string{OptionTLSRootCerts: earlyPEM}, "is not valid yet. Check the clocks"},
		"another name": {other, map[string]string{OptionTLSRootCerts: otherPEM},
			"is not for 127.0.0.1. Connect with a name the certificate is for, or set chargewire.tls.server_name to it."},
		"another server_name": {good, map[string]string{OptionTLSRootCerts: goodPEM, OptionTLSServerName: "db.example"},
			"is not for db.example, the name chargewire.tls.server_name sets."},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewUnstartedServer(http.NotFoundHandler())
			server.Config.ErrorLog = nil
			server.TLS = &tls.Config{Certificates: []tls.Certificate{tc.server}}
			server.StartTLS()
			defer server.Close()
			options := map[string]string{adbc.OptionKeyURI: server.URL}
			for key, value := range tc.options {
				options[key] = value
			}
			message := failToConnect(t, adbc.StatusIO, options)
			assertSays(t, message, "TLS failure with "+server.URL+": the server's certificate", tc.says)
			assertNotSays(t, message, "skip_verify")
		})
	}
}

// A server that only talks to clients with a certificate names the options.
func TestConnectClientCertificateRequired(t *testing.T) {
	server := httptest.NewUnstartedServer(http.NotFoundHandler())
	pair, trust := certificate(t, "127.0.0.1", time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, ClientAuth: tls.RequireAnyClientCert, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()
	message := failToConnect(t, adbc.StatusUnauthenticated, map[string]string{adbc.OptionKeyURI: server.URL, OptionTLSRootCerts: trust})
	assertSays(t, message, "TLS failure with "+server.URL, "Set chargewire.tls.client_cert and chargewire.tls.client_key.", "certificate_required")
}

// Options that hold no PEM text: named, and never repeated.
func TestConnectPEMOptions(t *testing.T) {
	ca := newTestCA(t)
	block, _ := pem.Decode([]byte(ca.clientKeyPEM))
	bareKey := base64.StdEncoding.EncodeToString(block.Bytes)
	for option, options := range map[string]map[string]string{
		OptionTLSRootCerts:  {OptionTLSRootCerts: bareKey},
		OptionTLSClientCert: {OptionTLSClientCert: "/etc/client.pem", OptionTLSClientKey: ca.clientKeyPEM},
		OptionTLSClientKey:  {OptionTLSClientCert: ca.clientCertPEM, OptionTLSClientKey: bareKey},
	} {
		options[adbc.OptionKeyURI] = "chargewire://127.0.0.1:9"
		message := failToConnect(t, adbc.StatusInvalidArgument, options)
		assertSays(t, message, option+" holds no PEM", "not a file's path")
		assertNotSays(t, message, bareKey, "/etc/client.pem")
	}
	// Both PEM, and not a pair.
	_, otherKey := ca.issue(t, "other", nil, false)
	message := failToConnect(t, adbc.StatusInvalidArgument, map[string]string{adbc.OptionKeyURI: "chargewire://127.0.0.1:9",
		OptionTLSClientCert: ca.clientCertPEM, OptionTLSClientKey: otherKey})
	assertSays(t, message, OptionTLSClientCert+" and "+OptionTLSClientKey+" cannot be used")
}

// A refused sign-in says when there was no password to refuse; the driver
// asks the server first, which may take an empty one.
func TestConnectWithoutAPassword(t *testing.T) {
	f := newFakeChargewire(t)
	refuse := func(w http.ResponseWriter, _ *http.Request) bool {
		fakeDetailedProblem(w, http.StatusUnauthorized, protocol.CodeInvalidCredentials, "the user name or password is not correct")
		return true
	}
	f.setToken(refuse)
	uri := map[string]string{adbc.OptionKeyURI: f.server.URL}
	message := failToConnect(t, adbc.StatusUnauthenticated, map[string]string{adbc.OptionKeyURI: f.server.URL, adbc.OptionKeyPassword: ""})
	assertSays(t, message, "signing in to "+f.server.URL+": the user name or password is not correct; no password was given (option password)")
	assertNotSays(t, failToConnect(t, adbc.StatusUnauthenticated, uri), "was given")

	f.setToken(func(http.ResponseWriter, *http.Request) bool { return false })
	if _, _, err := openWith(t, map[string]string{adbc.OptionKeyURI: f.server.URL, adbc.OptionKeyUsername: "u"}); err != nil {
		t.Fatalf("a server that takes an empty password: %v", err)
	}
}

// Once the server has answered, a break is not blamed on the address or TLS.
func TestLaterFailuresDontBlameTheSettings(t *testing.T) {
	f := newFakeChargewire(t)
	var broken atomic.Bool
	next := f.server.Config.Handler
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if broken.Load() {
			panic(http.ErrAbortHandler)
		}
		next.ServeHTTP(w, r)
	}))
	defer server.Close()
	_, cnxn, err := openWith(t, map[string]string{adbc.OptionKeyURI: server.URL, adbc.OptionKeyUsername: "u", adbc.OptionKeyPassword: "p",
		OptionRetryMaxAttempts: "1"})
	if err != nil {
		t.Fatal(err)
	}
	broken.Store(true)
	err = createTable(context.Background(), cnxn)
	if err == nil {
		t.Fatal("the statement ran")
	}
	assertSays(t, err.Error(), "Connection to "+server.URL+" failed: the connection broke before the server's answer.")
	assertNotSays(t, err.Error(), "?tls", "https://", "host and port")
	server.Close()
	if err = createTable(context.Background(), cnxn); err == nil {
		t.Fatal("the statement ran")
	}
	assertSays(t, err.Error(), "Cannot connect to "+server.URL+": nothing accepted the connection. Check that the server is still running.")
}

// A proxy from the environment is named, without its password.
func TestConnectThroughAProxy(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	base, err := parseURI("chargewire://db.example:31337")
	if err != nil {
		t.Fatal(err)
	}
	transport, err := transportFor(base, tlsOptions{}, time.Second, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	transport.Proxy = func(*http.Request) (*url.URL, error) {
		return url.Parse("http://me:" + connectTestPassword + "@" + addr)
	}
	client := protocol.NewClient(protocol.Config{BaseURL: base, HTTPClient: &http.Client{Transport: transport}, MaxAttempts: 1,
		Explain: (&connectAdvice{proxy: transport.Proxy}).explain})
	_, err = client.Discover(context.Background())
	if err == nil {
		t.Fatal("discovered")
	}
	message := connectError(err, client).Error()
	assertSays(t, message, "Cannot connect to https://db.example:31337: the environment sets the proxy "+addr+" for it")
	assertNotSays(t, message, connectTestPassword)
}
