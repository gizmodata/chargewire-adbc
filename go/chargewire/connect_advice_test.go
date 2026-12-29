// Licensed under the Apache License, Version 2.0.

package chargewire

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/gizmodata/chargewire-adbc/go/v2/internal/protocol"
)

// shortSignInLimit makes the connect timeout the limit of each sign-in and
// session request too, instead of at least two minutes.
func shortSignInLimit(t *testing.T) {
	saved := protocol.SignInLimit
	protocol.SignInLimit = 0
	t.Cleanup(func() { protocol.SignInLimit = saved })
}

// around is a fake server whose requests handle may answer first.
func around(t *testing.T, handle func(w http.ResponseWriter, r *http.Request) bool) (uri string) {
	next := newFakeChargewire(t).server.Config.Handler
	return "http://" + answering(t, func(w http.ResponseWriter, r *http.Request) {
		if !handle(w, r) {
			next.ServeHTTP(w, r)
		}
	})
}

// Each attempt to sign in or open a session has the whole limit, and waiting
// between them doesn't count: together they may take far longer.
func TestEachSignInAttemptHasItsOwnLimit(t *testing.T) {
	shortSignInLimit(t)
	const timeout = 3 * time.Second
	for _, path := range []string{"/chargewire/v1/auth/token", "/chargewire/v1/sessions"} {
		var calls atomic.Int32
		uri := around(t, func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path != path {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			switch calls.Add(1) {
			case 1:
				time.Sleep(timeout * 2 / 3)
				w.WriteHeader(http.StatusBadGateway)
				return true
			case 2:
				w.Header().Set("Retry-After", "4")
				w.WriteHeader(http.StatusServiceUnavailable)
				return true
			}
			time.Sleep(timeout * 2 / 3)
			return false
		})
		start := time.Now()
		if _, _, err := openWith(t, map[string]string{adbc.OptionKeyURI: uri, OptionConnectTimeout: "3",
			adbc.OptionKeyUsername: "u", adbc.OptionKeyPassword: "p"}); err != nil {
			t.Errorf("%s after %s: %v", path, time.Since(start), err)
		}
	}
}

// A limit that ends the wait is what the message is about, whatever an
// earlier attempt met; that comes second.
func TestTheLimitIsNamedAfterAnEarlierFailure(t *testing.T) {
	shortSignInLimit(t)
	for _, path := range []string{"/chargewire", "/chargewire/v1/auth/token"} {
		var calls atomic.Int32
		uri := around(t, func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path != path {
				return false
			}
			_, _ = io.Copy(io.Discard, r.Body)
			if calls.Add(1) == 1 {
				http.Error(w, "no backend", http.StatusBadGateway)
				return true
			}
			<-r.Context().Done()
			return true
		})
		message := failToConnect(t, adbc.StatusTimeout, map[string]string{adbc.OptionKeyURI: uri, OptionConnectTimeout: "1",
			OptionRetryMaxAttempts: "4"})
		assertSays(t, message, "Timed out ", OptionConnectTimeout+" sets how long", "An earlier attempt failed: ", "no backend")
		if got := calls.Load(); got != 2 {
			t.Errorf("%s: sent %d times: again after the limit", path, got)
		}
	}
}

// The smallest timeout is still one, and one attempt may use all of a long one.
func TestConnectTimeoutAtItsEnds(t *testing.T) {
	message := failToConnect(t, adbc.StatusTimeout, map[string]string{adbc.OptionKeyURI: "chargewire://" + silent(t), OptionConnectTimeout: "1e-10"})
	assertSays(t, message, "Timed out", OptionConnectTimeout)
	base := &url.URL{Scheme: "https", Host: "db.example"}
	for _, tc := range []struct {
		timeout  time.Duration
		attempts int
		want     time.Duration
	}{{20 * time.Second, 1, 20 * time.Second}, {30 * time.Second, 4, 10 * time.Second}, {60 * time.Second, 2, 30 * time.Second}, {0, 1, 0}} {
		transport, err := transportFor(base, tlsOptions{}, tc.timeout, tc.attempts, nil)
		if err != nil || transport.TLSHandshakeTimeout < tc.want || tc.want == 0 && transport.TLSHandshakeTimeout != 0 {
			t.Errorf("%s, %d attempts: the TLS handshake gets %s, %v", tc.timeout, tc.attempts, transport.TLSHandshakeTimeout, err)
		}
	}
}

// issue signs template with parent (nil: itself), and returns the certificate,
// its PEM, and its parsed form to sign others with.
func issue(t *testing.T, template *x509.Certificate, parent *tls.Certificate) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template.SerialNumber = big.NewInt(time.Now().UnixNano())
	template.NotBefore = time.Now().Add(-time.Hour)
	if template.NotAfter.IsZero() {
		template.NotAfter = time.Now().Add(time.Hour)
	}
	template.BasicConstraintsValid = true
	signer, signingKey := template, any(key)
	if parent != nil {
		signer, signingKey = parent.Leaf, parent.PrivateKey
	}
	der, err := x509.CreateCertificate(rand.Reader, template, signer, &key.PublicKey, signingKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf},
		string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

func tlsServer(t *testing.T, config *tls.Config) string {
	t.Helper()
	server := httptest.NewUnstartedServer(newFakeChargewire(t).server.Config.Handler)
	server.TLS = config
	server.StartTLS()
	t.Cleanup(server.Close)
	return server.URL
}

var loopback = []net.IP{net.IPv4(127, 0, 0, 1)}

// What the message tells the user to do makes the connection work.
func TestCertificateAdviceWorks(t *testing.T) {
	connects := func(t *testing.T, uri, rootCerts string) {
		t.Helper()
		if _, _, err := openWith(t, map[string]string{adbc.OptionKeyURI: uri, OptionTLSRootCerts: rootCerts,
			adbc.OptionKeyUsername: "u", adbc.OptionKeyPassword: "p"}); err != nil {
			t.Errorf("after following the advice: %v", err)
		}
	}
	t.Run("intermediate CA", func(t *testing.T) {
		root, rootPEM := issue(t, &x509.Certificate{Subject: pkix.Name{CommonName: "Test Root"}, IsCA: true}, nil)
		middle, middlePEM := issue(t, &x509.Certificate{Subject: pkix.Name{CommonName: "Test Intermediate"}, IsCA: true}, &root)
		leaf, _ := issue(t, &x509.Certificate{Subject: pkix.Name{CommonName: "db"}, IPAddresses: loopback}, &middle)
		uri := tlsServer(t, &tls.Config{Certificates: []tls.Certificate{leaf}})
		message := failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: uri, OptionTLSRootCerts: rootPEM})
		assertSays(t, message, OptionTLSRootCerts+" does not have the CA certificate that signed it",
			"add the CA certificate that signed it (Test Intermediate) to it", "or have the server send its intermediate CA certificates too")
		connects(t, uri, rootPEM+middlePEM)
		assertSays(t, failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: uri}),
			"set "+OptionTLSRootCerts+" to the CA certificate that signed it (Test Intermediate)")
		connects(t, uri, middlePEM)
	})
	t.Run("Common Name only", func(t *testing.T) {
		pair, trust := issue(t, &x509.Certificate{Subject: pkix.Name{CommonName: "localhost"}, IsCA: true}, nil)
		uri := strings.Replace(tlsServer(t, &tls.Config{Certificates: []tls.Certificate{pair}}), "127.0.0.1", "localhost", 1)
		message := failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: uri, OptionTLSRootCerts: trust})
		assertSays(t, message, "Give the server a certificate with localhost as a subject alternative name.")
		assertNotSays(t, message, OptionTLSServerName, "Connect with a name")
		pair, trust = issue(t, &x509.Certificate{DNSNames: []string{"localhost"}, IsCA: true}, nil)
		connects(t, strings.Replace(tlsServer(t, &tls.Config{Certificates: []tls.Certificate{pair}}), "127.0.0.1", "localhost", 1), trust)
	})
	t.Run("self-signed for ten years", func(t *testing.T) { // macOS refuses it for its lifetime
		pair, trust := issue(t, &x509.Certificate{Subject: pkix.Name{CommonName: "db"}, IPAddresses: loopback, IsCA: true,
			NotAfter: time.Now().AddDate(10, 0, 0)}, nil)
		uri := tlsServer(t, &tls.Config{Certificates: []tls.Certificate{pair}})
		message := failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: uri})
		assertSays(t, message, "set "+OptionTLSRootCerts+" to the CA certificate that signed it, in PEM form (for a self-signed certificate, the certificate itself)")
		connects(t, uri, trust)
	})
}

func TestRefusedClientCertificate(t *testing.T) {
	server, trust := issue(t, &x509.Certificate{IPAddresses: loopback, IsCA: true}, nil)
	accepted, acceptedPEM := issue(t, &x509.Certificate{Subject: pkix.Name{CommonName: "clients"}, IsCA: true}, nil)
	client := func(parent *tls.Certificate) map[string]string {
		pair, text := issue(t, &x509.Certificate{Subject: pkix.Name{CommonName: "app"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, parent)
		der, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
		if err != nil {
			t.Fatal(err)
		}
		return map[string]string{OptionTLSRootCerts: trust, OptionTLSClientCert: text,
			OptionTLSClientKey: string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))}
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM([]byte(acceptedPEM))
	uri := tlsServer(t, &tls.Config{Certificates: []tls.Certificate{server}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool})
	other := client(nil)
	other[adbc.OptionKeyURI] = uri
	assertSays(t, failToConnect(t, adbc.StatusUnauthenticated, other), "None was sent, because the one in "+OptionTLSClientCert+
		" is not signed by a CA the server accepts: use one that is")
	good := client(&accepted)
	good[adbc.OptionKeyURI], good[adbc.OptionKeyUsername], good[adbc.OptionKeyPassword] = uri, "u", "p"
	if _, _, err := openWith(t, good); err != nil {
		t.Errorf("after following the advice: %v", err)
	}
	// A server that doesn't say whom it accepts, and then refuses.
	other[adbc.OptionKeyURI] = tlsServer(t, &tls.Config{Certificates: []tls.Certificate{server}, ClientAuth: tls.RequireAnyClientCert,
		VerifyPeerCertificate: func([][]byte, [][]*x509.Certificate) error { return errors.New("no") }})
	assertSays(t, failToConnect(t, adbc.StatusIO, other), "the server refused the client certificate ("+OptionTLSClientCert+
		"): use one that is made for client authentication, is still valid, and is signed by a CA the server accepts")
	// TLS 1.2 has no alert of its own for a missing certificate.
	assertSays(t, failToConnect(t, adbc.StatusIO, map[string]string{OptionTLSRootCerts: trust, adbc.OptionKeyURI: tlsServer(t, &tls.Config{
		Certificates: []tls.Certificate{server}, ClientAuth: tls.RequireAnyClientCert, MaxVersion: tls.VersionTLS12})}),
		"If it requires a client certificate, set "+OptionTLSClientCert+" and "+OptionTLSClientKey+".")
}

// A failure on this computer, or of its network, is not the server's.
func TestLocalFailuresAreNotTheServers(t *testing.T) {
	dial := func(errno syscall.Errno) error {
		return &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", errno)}
	}
	for _, tc := range []struct {
		err  error
		says string
	}{
		{dial(syscall.EMFILE), "too many files and connections open"},
		{&net.DNSError{Err: "dial udp: socket: too many open files", Name: "db.example"}, "too many files and connections open"},
		{dial(syscall.EADDRNOTAVAIL), "no free port"},
		{dial(syscall.EACCES), "does not allow the connection"},
		{dial(10024), "too many files and connections open"}, // Winsock's own numbers
		{dial(10065), "no route to it"},
		{dial(syscall.EHOSTUNREACH), "no route to it"},
		{dial(syscall.ENETUNREACH), "no route to it"},
		{dial(syscall.EIO), "the connection could not be made"},
	} {
		message := (&connectAdvice{}).explain(&protocol.Failure{Err: tc.err, Stage: protocol.StageDial, Server: &url.URL{Scheme: "https", Host: "db.example"}})
		assertSays(t, message, "Cannot connect to https://db.example:443: ", tc.says)
		assertNotSays(t, message, "nothing accepted")
	}
}

func TestConnectRedirects(t *testing.T) {
	loop := answering(t, func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, r.URL.Path+"/x", http.StatusFound) })
	message := failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: "http://" + loop})
	assertSays(t, message, "http://"+loop+" answered, but with one redirect after another")
	assertNotSays(t, message, "unencrypted", "TLS")
	other := silent(t)
	away := answering(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://"+other+"/", http.StatusFound)
	})
	message = failToConnect(t, adbc.StatusTimeout, map[string]string{adbc.OptionKeyURI: "http://" + away, OptionConnectTimeout: "0.5"})
	assertSays(t, message, "The server redirected the request to "+other)
}

// A TLS server that answers a plain request with a TLS alert.
func TestConnectPlainToTLSAlert(t *testing.T) {
	addr := afterFirstRead(t, "\x15\x03\x01\x00\x02\x02\x46")
	assertSays(t, failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: "chargewire://" + addr + "?tls=false"}),
		"the server uses TLS, and the connection is unencrypted. To use TLS, remove ?tls=false from the URI.")
}

// What a proxy says is the proxy's, and says nothing about the server's TLS.
func TestProxyRefusals(t *testing.T) {
	discover := func(proxy func(*http.Request) (*url.URL, error)) string {
		base := &url.URL{Scheme: "https", Host: "db.example:31337", Path: "/chargewire"}
		transport, err := transportFor(base, tlsOptions{}, time.Second, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		transport.Proxy = proxy
		client := protocol.NewClient(protocol.Config{BaseURL: base, HTTPClient: &http.Client{Transport: transport}, MaxAttempts: 1,
			ConnectTimeout: time.Second, Explain: (&connectAdvice{proxy: proxy, rawURI: "chargewire://db.example:31337"}).explain})
		_, err = client.Discover(context.Background())
		if err == nil {
			t.Fatal("discovered")
		}
		message := connectError(err, client).Error()
		assertSays(t, message, "https://db.example:31337")
		assertNotSays(t, message, connectTestPassword, "tls=false", "http://", "TLS")
		return message
	}
	for status, says := range map[string]string{
		"403 Forbidden":                     "refused the connection (HTTP 403). Ask who runs it",
		"407 Proxy Authentication Required": "refused the connection (HTTP 407). It wants a user name and password",
		"502 Bad Gateway":                   "refused the connection (HTTP 502). It may not be able to reach the server",
		"":                                  "the proxy accepted the connection, and did not connect to the server",
	} {
		addr := listen(t, func(conn net.Conn) {
			if _, err := http.ReadRequest(bufio.NewReader(conn)); err == nil && status != "" {
				_, _ = io.WriteString(conn, "HTTP/1.1 "+status+"\r\nContent-Length: 0\r\n\r\n")
			}
			_, _ = io.Copy(io.Discard, conn)
		})
		assertSays(t, discover(func(*http.Request) (*url.URL, error) {
			return url.Parse("http://me:" + connectTestPassword + "@" + addr)
		}), "the proxy ", says)
	}
	assertSays(t, discover(func(*http.Request) (*url.URL, error) {
		return nil, errors.New(`invalid proxy address "http://me:` + connectTestPassword + `@x:y"`)
	}), "is not a valid URL")
}

// No part of a uri that may hold a password is repeated, wherever it stands.
func TestURIsAreNotRepeated(t *testing.T) {
	refused := listen(t, func(net.Conn) {})
	host, port, _ := net.SplitHostPort(refused)
	for _, uri := range []string{
		"chargewire://" + refused + "?password=hunter2", "chargewire://" + refused + "?hunter2=x", "chargewire://" + refused + "?tls=hunter2",
		"http://" + refused + "?token=hunter2", "chargewire://hunter2@" + refused, "chargewire://u:hunter2@" + refused,
		"chargewire://u:a/hunter2@" + refused, "chargewire://u:a#hunter2@" + refused, "chargewire://u:a?hunter2@" + refused,
		"chargewire://u:hunter2:x@" + refused, "chargewire://u:hunter2;x@" + refused, "chargewire://u:hunter2%@" + refused,
		"chargewire:u:hunter2@" + refused, "hunter2://" + refused, "hunter2:" + refused, "chargewire:///hunter2",
		"u:hunter2@" + refused, "u:hunter2@h", refused + "/hunter2", " chargewire://u:hunter2@" + refused,
		// A password that begins with digits: a user name and port to url.Parse.
		"chargewire://" + host + ":" + port + "/hunter2@db.example", "chargewire://" + host + ":" + port + "#hunter2@db.example",
	} {
		db, err := NewDriver(nil).NewDatabaseWithContext(context.Background(), map[string]string{adbc.OptionKeyURI: uri,
			OptionRetryMaxAttempts: "1", OptionConnectTimeout: "5"})
		if err == nil {
			_, err = db.Open(context.Background())
			_ = db.Close(context.Background())
		}
		if err == nil {
			t.Fatal("connected")
		}
		assertNotSays(t, err.Error(), "hunter2", "%!")
		if strings.HasSuffix(uri, "@db.example") {
			assertSays(t, err.Error(), "Put no credentials in the uri")
			assertNotSays(t, err.Error(), port)
		}
	}
	for uri, says := range map[string]string{
		"chargewire://h?tsl=false":         "unknown parameter: the only one it can have is tls",
		"chargewire://h?user=u&password=p": "unknown parameter(s) password, user: credentials do not belong in the uri",
		"http://h?tls=false":               "unknown parameter: an https:// or http:// one has none",
		"chargewire://h?tls=maybe":         "its tls parameter must be true or false",
	} {
		assertSays(t, failToConnect(t, adbc.StatusInvalidArgument, map[string]string{adbc.OptionKeyURI: uri}), "invalid uri: ", says)
	}
}

func TestAccessTokenWithALineBreak(t *testing.T) {
	message := failToConnect(t, adbc.StatusIO, map[string]string{adbc.OptionKeyURI: newFakeChargewire(t).server.URL,
		adbc.OptionKeyUsername: "", adbc.OptionKeyPassword: "", OptionAccessToken: connectTestPassword + "\n"})
	assertSays(t, message, "the access token ("+OptionAccessToken+") has a character that can't be sent, such as a line break")
}

// An @ in the uri's path hides the server's name only until a session is open.
func TestServerIsNamedOnceASessionIsOpen(t *testing.T) {
	next := newFakeChargewire(t).server.Config.Handler
	var refuse, broken atomic.Bool
	addr := answering(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case broken.Load():
			panic(http.ErrAbortHandler)
		case refuse.Load() && strings.HasSuffix(r.URL.Path, "/token"):
			fakeDetailedProblem(w, http.StatusUnauthorized, protocol.CodeInvalidCredentials, "no")
			return
		}
		r.URL.Path = "/chargewire" + strings.TrimPrefix(r.URL.Path, "/team@x")
		next.ServeHTTP(w, r)
	})
	uri := map[string]string{adbc.OptionKeyURI: "http://" + addr + "/team@x"}
	refuse.Store(true)
	message := failToConnect(t, adbc.StatusUnauthenticated, uri)
	assertSays(t, message, "signing in to the server: no")
	assertNotSays(t, message, addr, "team@x")
	refuse.Store(false)
	uri[adbc.OptionKeyUsername], uri[adbc.OptionKeyPassword], uri[OptionRetryMaxAttempts] = "u", "p", "1"
	_, cnxn, err := openWith(t, uri)
	if err != nil {
		t.Fatal(err)
	}
	broken.Store(true)
	if err = createTable(context.Background(), cnxn); err == nil {
		t.Fatal("the statement ran")
	}
	assertSays(t, err.Error(), "Connection to http://"+addr+" failed: the connection broke before the server's answer.")
	assertNotSays(t, err.Error(), "credentials", "team@x")
}

// Closing the database ends the wait for a session that opening gave up on,
// after closing the session when its id has come; without that, the wait ends
// by itself. The session is created once.
func TestCloseEndsTheWaitForALateSession(t *testing.T) {
	shortSignInLimit(t)
	saved := protocol.LateSessionWait
	t.Cleanup(func() { protocol.LateSessionWait = saved })
	// giveUp opens a session that isn't answered until answer is closed.
	var creations atomic.Int32
	giveUp := func(t *testing.T) (db adbc.DatabaseWithContext, answer, left, deleting chan struct{}, deleted *atomic.Bool) {
		answer, left, deleting, deleted = make(chan struct{}), make(chan struct{}), make(chan struct{}), &atomic.Bool{}
		uri := around(t, func(w http.ResponseWriter, r *http.Request) bool {
			switch {
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/sessions"):
				creations.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				select {
				case <-answer:
				case <-r.Context().Done():
					close(left)
				}
			case r.Method == http.MethodDelete:
				close(deleting)
				time.Sleep(500 * time.Millisecond)
				deleted.Store(r.Context().Err() == nil)
			}
			return false
		})
		db, err := NewDriver(nil).NewDatabaseWithContext(context.Background(), map[string]string{adbc.OptionKeyURI: uri,
			adbc.OptionKeyUsername: "u", adbc.OptionKeyPassword: "p", OptionConnectTimeout: "1"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Open(context.Background()); adbcStatus(err) != adbc.StatusTimeout {
			t.Fatalf("error %v", err)
		}
		assertSays(t, err.Error(), "Timed out waiting for the server's response from "+uri+".", OptionConnectTimeout+" sets how long")
		return db, answer, left, deleting, deleted
	}
	within := func(t *testing.T, what string, done <-chan struct{}) {
		t.Helper()
		select {
		case <-done:
		case <-time.After(slowRunner):
			t.Fatal(what)
		}
	}
	t.Run("silent server", func(t *testing.T) {
		protocol.LateSessionWait = time.Hour
		db, answer, left, _, _ := giveUp(t)
		defer close(answer)
		closed := make(chan struct{})
		go func() { _ = db.Close(context.Background()); close(closed) }()
		within(t, "Close hung", closed)
		within(t, "the request goes on after Close", left)
	})
	t.Run("known session", func(t *testing.T) {
		protocol.LateSessionWait = time.Hour
		db, answer, _, deleting, deleted := giveUp(t)
		close(answer)
		within(t, "the session stayed open", deleting)
		_ = db.Close(context.Background())
		if !deleted.Load() {
			t.Error("Close cut the session's end short")
		}
		if got := creations.Load(); got != 2 { // this one, and the subtest's before
			t.Errorf("%d sessions were created", got)
		}
	})
	t.Run("never closed", func(t *testing.T) {
		protocol.LateSessionWait = 0
		db, answer, left, _, _ := giveUp(t)
		defer close(answer)
		within(t, "the request goes on", left)
		_ = db.Close(context.Background())
	})
}
