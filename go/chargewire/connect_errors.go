// Licensed under the Apache License, Version 2.0.

package chargewire

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode"

	"github.com/gizmodata/chargewire-adbc/go/v2/internal/protocol"
)

// connectAdvice says why a server could not be reached, and which option to
// look at, under the names the driver's user types.
type connectAdvice struct {
	host *Host
	// rawURI is the uri option as given, which says how to turn TLS on or off:
	// ?tls=false for chargewire:// (and URIs built on it, such as
	// hardcharger://), http:// or https:// otherwise.
	rawURI string
	tls    tlsOptions
	proxy  func(*http.Request) (*url.URL, error)
}

// explain is protocol.Config.Explain. Its text never repeats an option's
// value other than host names, and ends with Go's error in brackets.
func (a *connectAdvice) explain(f *protocol.Failure) string {
	if protocol.MayHoldCredentials(f.Server) {
		return "Cannot connect to the server the uri names: the uri has an @ after its host, so part of a user name or " +
			"password may have been taken for the host or port. Put no credentials in the uri; use the username and " +
			"password options."
	}
	server := protocol.ServerName(f.Server)
	if f.Page != nil {
		return a.explainPage(f, server)
	}
	proxy, err := a.proxyFor(f.Server)
	if err != nil { // Go's error quotes the setting, which may hold a password
		return "Cannot connect to " + server + ": the environment sets a proxy for it (HTTPS_PROXY or HTTP_PROXY) that is " +
			"not a valid URL. Correct it, or add the server's host to NO_PROXY."
	}
	return a.explainError(f, server, proxy) + a.redirected(f) + " [" + technicalText(f.Err) + "]" + earlier(f)
}

func (a *connectAdvice) explainError(f *protocol.Failure, server, proxy string) string {
	if f.Refusal != nil {
		return "TLS failure with " + server + ": " + f.Refusal.Detail + ". " + a.clientCertificate(f.Refusal)
	}
	if refusal, ok := errors.AsType[*protocol.ProxyRefusal](f.Err); ok {
		return "Cannot connect to " + server + ": " + proxyRefused(proxy, refusal.Status)
	}
	if protocol.BadHeader(f.Err) {
		return "Cannot sign in to " + server + ": the access token (" + a.host.spelling(OptionAccessToken) + ") has a character " +
			"that can't be sent, such as a line break. Give the token alone."
	}
	if text := localProblem(f.Err); text != "" {
		return "Cannot connect to " + server + ": " + text
	}
	if text := a.explainTimeout(f, server); text != "" {
		return text + via(proxy)
	}
	if strings.Contains(f.Err.Error(), "stopped after 10 redirects") {
		return server + " answered, but with one redirect after another, which a Chargewire server doesn't. Check the " +
			"host and port, and any proxy in front of the server." + via(proxy)
	}
	if f.Stage == protocol.StageAnswer {
		if f.Answered {
			return server + " sent an answer that is not a Chargewire server's."
		}
		if f.Server.Scheme == "http" && strings.Contains(f.Err.Error(), `malformed HTTP response "\x15\x03`) {
			// A TLS alert record, in answer to a plain request.
			return "Connection to " + server + " failed: the server uses TLS, and the connection is unencrypted. To use " +
				"TLS, " + a.tlsOn() + "."
		}
		return a.notChargewire(f, server) + via(proxy)
	}
	if text := a.explainTLS(f, server); text != "" {
		return text
	}
	if text := a.explainDial(f, server, proxy); text != "" {
		return text
	}

	switch {
	case f.Answered:
		return "Connection to " + server + " failed: the connection broke before the server's answer."
	case f.Server.Scheme == "http":
		return "Connection to " + server + " failed: " + a.noPlainAnswer() + via(proxy)
	case f.Stage == protocol.StageTLS:
		return "Connection to " + server + " failed: the server closed the connection instead of answering the TLS " +
			"handshake. Check the host and port; if the server is meant to run without TLS, " + a.tlsOff() +
			" (the password is then sent unencrypted)." + via(proxy)
	}
	return "Connection to " + server + " failed: the server did not answer as a Chargewire server does. Check the " +
		"host and port." + via(proxy)
}

// explainDial is a connection that was never made, for a reason other than
// time; "" for anything else.
func (a *connectAdvice) explainDial(f *protocol.Failure, server, proxy string) string {
	dns, lookup := errors.AsType[*net.DNSError](f.Err)
	dial, dialing := errors.AsType[*net.OpError](f.Err)
	dialing = dialing && (dial.Op == "dial" || dial.Op == "proxyconnect") || f.Stage == protocol.StageDial
	text := "Cannot connect to " + server + ": "
	switch {
	case !lookup && !dialing && f.Stage != protocol.StageProxy:
		return ""
	case proxy != "":
		// Go's error doesn't always say whether the proxy or the server failed.
		return text + "the environment sets the proxy " + proxy + " for it, and the connection failed. Check that the " +
			"proxy is right and running, and that the server's host and port are right."
	case lookup && dns.IsNotFound:
		return text + "the host name " + f.Server.Hostname() + " was not found. Check its spelling, and that this " +
			"computer is on the network (or VPN) that knows it."
	case lookup:
		return text + "looking up the host name " + f.Server.Hostname() + " failed. Check this computer's network and DNS."
	case f.Answered:
		return text + dialProblem(f.Err) + ". Check that the server is still running."
	}
	return text + dialProblem(f.Err) + ". Check that the server is running, and that the host and port are right."
}

func dialProblem(err error) string {
	switch {
	case isErrno(err, wsaConnectionRefused, syscall.ECONNREFUSED):
		return "nothing accepted the connection"
	case isErrno(err, wsaNetworkUnreachable, syscall.ENETUNREACH), isErrno(err, wsaHostUnreachable, syscall.EHOSTUNREACH):
		return "this computer has no route to it (a network or VPN may be off)"
	}
	return "the connection could not be made"
}

// localProblem is a connection this computer could not even try to make, or
// "". The server has no part in it.
func localProblem(err error) string {
	switch {
	case isErrno(err, wsaTooManyFiles, syscall.EMFILE, syscall.ENFILE), strings.Contains(err.Error(), "too many open files"):
		// Go keeps only the text when looking up the host name fails so.
		return "this program, or this computer, has too many files and connections open to make another. Close some, or " +
			"raise the limit."
	case isErrno(err, wsaAddressNotAvailable, syscall.EADDRNOTAVAIL), isErrno(err, wsaNoBuffers, syscall.ENOBUFS):
		return "this computer has no free port or memory for another connection, or the address can't be connected to. " +
			"Close connections that are no longer needed, and check the host and port."
	case isErrno(err, wsaAccess, syscall.EACCES, syscall.EPERM):
		return "this computer does not allow the connection. Check its firewall, and what this program may do."
	}
	return ""
}

// Winsock's errors, which Go reports under their own numbers on Windows.
const (
	wsaAccess              = syscall.Errno(10013)
	wsaTooManyFiles        = syscall.Errno(10024)
	wsaAddressNotAvailable = syscall.Errno(10049)
	wsaNetworkUnreachable  = syscall.Errno(10051)
	wsaNoBuffers           = syscall.Errno(10055)
	wsaConnectionRefused   = syscall.Errno(10061)
	wsaHostUnreachable     = syscall.Errno(10065)
)

func isErrno(err error, these ...syscall.Errno) bool {
	errno, ok := errors.AsType[syscall.Errno](err)
	return ok && slices.Contains(these, errno)
}

// explainPage is an answer with an error status that isn't a Chargewire
// server's.
func (a *connectAdvice) explainPage(f *protocol.Failure, server string) string {
	said := strings.TrimSpace(f.Page.Detail)
	proxy, _ := a.proxyFor(f.Server)
	if proxy != "" && f.Page.Status == http.StatusProxyAuthRequired {
		return "Cannot connect to " + server + ": " + strings.TrimSuffix(proxyRefused(proxy, f.Page.Status), ".") + pageText(said)
	}
	if f.Server.Scheme == "http" && f.Page.Status == http.StatusBadRequest && strings.Contains(strings.ToLower(said), "https") {
		// Go's, nginx's and Apache's answer to a plain request on a TLS port.
		return "Connection to " + server + " failed: the server uses TLS, and the connection is unencrypted. To use TLS, " +
			a.tlsOn() + pageText(said)
	}
	text := a.notChargewire(f, server) + via(proxy)
	switch f.Page.Status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		text += " It may be a proxy whose server is not running"
	}
	return strings.TrimSuffix(text, ".") + pageText(said)
}

// proxyRefused is an HTTP proxy's own refusal: the server had no part in it.
func proxyRefused(proxy string, status int) string {
	text := "the proxy " + proxy + ", which the environment sets for it, refused the connection (HTTP " +
		strconv.Itoa(status) + "). "
	switch status {
	case http.StatusProxyAuthRequired:
		return text + "It wants a user name and password: put the right ones in the proxy's URL (HTTPS_PROXY or HTTP_PROXY)."
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return text + "It may not be able to reach the server: check that the server is running, and that the host and " +
			"port are right."
	}
	return text + "Ask who runs it to allow this server's host and port, or add the host to NO_PROXY to connect without it."
}

// pageText is what an error page said, unless it is markup.
func pageText(said string) string {
	if said == "" || strings.Contains(said, "<") {
		return ""
	}
	return ": " + printable(said)
}

func (a *connectAdvice) notChargewire(f *protocol.Failure, server string) string {
	if f.Server.Path == defaultBasePath { // any other path may be anything
		server += defaultBasePath
	}
	text := server + " answered, but not as a Chargewire server does. Check the host and port, and any proxy in front " +
		"of the server."
	if f.RedirectedToTLS {
		text += " It redirects to https; to use TLS, " + a.tlsOn() + "."
	}
	return text
}

// noPlainAnswer is a plain request that got no answer, which is how some
// servers that want TLS treat one.
func (a *connectAdvice) noPlainAnswer() string {
	return "the server did not answer an unencrypted request. If it uses TLS, " + a.tlsOn() + "; otherwise check the host and port."
}

// redirected names where the server sent the request, for a failure there.
func (a *connectAdvice) redirected(f *protocol.Failure) string {
	if f.RedirectedTo == "" {
		return ""
	}
	return " (The server redirected the request to " + printable(f.RedirectedTo) + ".)"
}

// earlier is why an earlier attempt failed, when time ran out in a later one.
func earlier(f *protocol.Failure) string {
	if f.Earlier == nil {
		return ""
	}
	return " An earlier attempt failed: " + printable(f.Earlier.Error())
}

// explainTimeout is a wait that took too long: the driver's own limit, or
// Go's for a dial or a TLS handshake. "" for anything else.
func (a *connectAdvice) explainTimeout(f *protocol.Failure, server string) string {
	timeout, ok := errors.AsType[net.Error](f.Err)
	if !ok || !timeout.Timeout() {
		return ""
	}
	stage := f.Stage
	if dial, ok := errors.AsType[*net.OpError](f.Err); ok && dial.Op == "dial" {
		stage = protocol.StageDial
	} else if strings.Contains(f.Err.Error(), "TLS handshake timeout") {
		stage = protocol.StageTLS
	}
	option := a.host.spelling(OptionConnectTimeout)
	waits := " " + option + " sets how long the driver waits."
	if f.Answered {
		waits = ""
		if f.Limit > 0 {
			waits = " " + option + " sets how long the driver waits, which here is at least " +
				strconv.Itoa(int(protocol.SignInLimit/time.Second)) + " seconds."
		}
		if stage >= protocol.StageRequest {
			return "Timed out waiting for the server's response from " + server + "." + waits
		}
		return "Timed out connecting to " + server + ". Check that the server is still running." + waits
	}
	switch text := "Timed out connecting to " + server; {
	case stage == protocol.StageProxy:
		return text + ": the proxy accepted the connection, and did not connect to the server. Check that the host and port " +
			"are right, and that the proxy can reach them." + waits
	case stage == protocol.StageDial:
		return text + ". Check the host and port, and that no firewall is in the way." + waits
	case stage == protocol.StageTLS:
		return text + ": it accepted the connection and did not answer the TLS handshake. Check that the host and port are " +
			"the server's." + waits
	case stage == protocol.StageRequest && f.Server.Scheme == "http":
		return text + ": " + a.noPlainAnswer() + waits
	}
	return "Timed out waiting for the server's response from " + server + ". Check that the host and port are the server's." + waits
}

// explainTLS says what is wrong with a TLS handshake, or "" when f isn't a
// TLS failure.
func (a *connectAdvice) explainTLS(f *protocol.Failure, server string) string {
	if protocol.SpeaksPlainHTTP(f.Err) {
		// Only the TLS hello was sent: no request and no credential reached
		// the server. The driver never falls back to plain HTTP by itself.
		off := a.tlsOff()
		return "The server at " + strings.TrimPrefix(server, "https://") + " speaks plain HTTP, not TLS. " + strings.ToUpper(off[:1]) + off[1:] +
			" to connect without encryption (the password is then sent unencrypted), or check the port."
	}
	failure := "TLS failure with " + server + ": "
	if invalid, ok := errors.AsType[x509.CertificateInvalidError](f.Err); ok {
		if invalid.Reason != x509.Expired {
			// A certificate that is no CA, a use it isn't for, ...: another CA
			// certificate would not help.
			return failure + "the server's certificate cannot be used. Check it on the server."
		}
		if invalid.Cert != nil && time.Now().Before(invalid.Cert.NotBefore) {
			return failure + "the server's certificate, or a CA certificate it relies on, is not valid yet. Check the " +
				"clocks of this computer and the server."
		}
		return failure + "the server's certificate, or a CA certificate it relies on, has expired. Renew it on the server."
	}
	if name, ok := errors.AsType[x509.HostnameError](f.Err); ok {
		if c := name.Certificate; c != nil && len(c.DNSNames)+len(c.IPAddresses) == 0 {
			// Clients have stopped reading the Common Name: only a new
			// certificate helps, not another name to connect with.
			return failure + "the server's certificate names no host in its subject alternative names, and a Common Name " +
				"alone doesn't count. Give the server a certificate with " + printable(name.Host) + " as a subject " +
				"alternative name."
		}
		option := a.host.spelling(OptionTLSServerName)
		if a.tls.serverName != "" {
			return failure + "the server's certificate is not for " + printable(a.tls.serverName) + ", the name " + option + " sets."
		}
		return failure + "the server's certificate is not for " + f.Server.Hostname() + ". Connect with a name the " +
			"certificate is for, or set " + option + " to it."
	}
	if authority, ok := errors.AsType[x509.UnknownAuthorityError](f.Err); ok {
		if strings.Contains(authority.Error(), "has expired or is not yet valid") {
			// The signer was found, but its own dates rule it out.
			return failure + "a CA certificate the server's certificate relies on has expired or is not valid yet. Renew " +
				"it, or check this computer's clock."
		}
		return failure + a.untrusted(authority.Cert)
	}
	if _, ok := errors.AsType[tls.RecordHeaderError](f.Err); ok {
		return failure + "the server's answer is not TLS. Check the host and port."
	}
	if verification, ok := errors.AsType[*tls.CertificateVerificationError](f.Err); ok {
		if a.tls.rootCerts == "" {
			// The operating system's verdict, whose rules (on macOS, a
			// lifetime of 825 days at most) don't apply to tls.root_certs.
			var last *x509.Certificate
			if n := len(verification.UnverifiedCertificates); n > 0 {
				last = verification.UnverifiedCertificates[n-1]
			}
			return failure + "this computer does not accept the server's certificate. " + a.privateCA(last)
		}
		return failure + "the server's certificate could not be verified."
	}
	if alert, ok := protocol.TLSAlert(f.Err); ok {
		return failure + a.refusedHandshake(alert)
	}
	return ""
}

// untrusted is a certificate that no trusted CA signed; cert is the last one
// of its chain whose signer is missing.
func (a *connectAdvice) untrusted(cert *x509.Certificate) string {
	if a.tls.rootCerts != "" {
		return "the server's certificate is not trusted: " + a.host.spelling(OptionTLSRootCerts) + " does not have the CA " +
			"certificate that signed it. If you trust this server, add" + a.signer(cert) + " to it, in PEM form (for a " +
			"self-signed certificate, the certificate itself), or have the server send its intermediate CA certificates too."
	}
	return "the server's certificate is not trusted. " + a.privateCA(cert)
}

func (a *connectAdvice) privateCA(cert *x509.Certificate) string {
	return "If the server uses a private CA or a self-signed certificate that you trust, set " +
		a.host.spelling(OptionTLSRootCerts) + " to" + a.signer(cert) + ", in PEM form (for a self-signed certificate, the " +
		"certificate itself)."
}

// signer is the CA certificate that signed cert, by name when it has one.
func (a *connectAdvice) signer(cert *x509.Certificate) string {
	if cert == nil || cert.Issuer.CommonName == "" || bytes.Equal(cert.RawIssuer, cert.RawSubject) {
		return " the CA certificate that signed it"
	}
	return " the CA certificate that signed it (" + printable(cert.Issuer.CommonName) + ")"
}

// TLS alerts (RFC 8446 §6) a server ends a handshake with.
const (
	alertHandshakeFailure       = 40
	alertBadCertificate         = 42
	alertUnsupportedCertificate = 43
	alertCertificateExpired     = 45
	alertCertificateUnknown     = 46
	alertUnknownCA              = 48
	alertAccessDenied           = 49
)

// refusedHandshake is what to do about a TLS alert from the server.
func (a *connectAdvice) refusedHandshake(alert uint8) string {
	option := a.host.spelling(OptionTLSClientCert)
	if a.tls.clientCert == "" {
		if alert == alertHandshakeFailure || alert == alertBadCertificate {
			// What TLS 1.2 servers say when they want a certificate.
			return "the server refused the handshake. If it requires a client certificate, set " + option + " and " +
				a.host.spelling(OptionTLSClientKey) + "."
		}
		return "the server refused the handshake."
	}
	refused := "the server refused the client certificate (" + option + "): "
	switch alert {
	case alertCertificateExpired:
		return refused + "it has expired or is not valid yet. Get a new one, or check the clocks of this computer and the server."
	case alertUnknownCA:
		return refused + "the server doesn't trust the CA that signed it. Use a certificate signed by a CA the server " +
			"accepts, followed in " + option + " by any intermediate CA certificates, or add that CA to the server's client CAs."
	case alertBadCertificate, alertUnsupportedCertificate, alertCertificateUnknown, alertAccessDenied:
		return refused + "use one that is made for client authentication, is still valid, and is signed by a CA the server " +
			"accepts, followed in " + option + " by any intermediate CA certificates."
	}
	return "the server refused the handshake."
}

// clientCertificate is what to do after the server refused the TLS handshake
// for the client's certificate.
func (a *connectAdvice) clientCertificate(refusal *protocol.Problem) string {
	options := a.host.spelling(OptionTLSClientCert) + " and " + a.host.spelling(OptionTLSClientKey)
	switch {
	case refusal.Code == protocol.CodeCertificateRevoked:
		return "Get a new certificate, and set " + options + " to it and its key."
	case a.tls.clientCert == "":
		return "Set " + options + "."
	}
	// Go sends none when the server's list of accepted CAs lacks its signer.
	return "None was sent, because the one in " + a.host.spelling(OptionTLSClientCert) + " is not signed by a CA the server " +
		"accepts: use one that is, followed by any intermediate CA certificates."
}

func (a *connectAdvice) tlsOff() string {
	if strings.HasPrefix(strings.ToLower(a.rawURI), "https:") {
		return "use an http:// URI instead of https://"
	}
	return "add ?tls=false to the URI"
}

func (a *connectAdvice) tlsOn() string {
	if strings.HasPrefix(strings.ToLower(a.rawURI), "http:") {
		return "use an https:// URI instead of http://"
	}
	return "remove ?tls=false from the URI"
}

// proxyFor is the HTTP proxy for server (HTTPS_PROXY, HTTP_PROXY), without
// any credentials, or "".
func (a *connectAdvice) proxyFor(server *url.URL) (string, error) {
	if a.proxy == nil {
		return "", nil
	}
	proxy, err := a.proxy(&http.Request{URL: server})
	if err != nil || proxy == nil {
		return "", err
	}
	return proxy.Host, nil
}

func via(proxy string) string {
	if proxy == "" {
		return ""
	}
	return " The environment sets the proxy " + proxy + " for it."
}

// technicalText is Go's error, without the method and URL net/http puts
// before it.
func technicalText(err error) string {
	if request, ok := errors.AsType[*url.Error](err); ok {
		err = request.Err
	}
	return printable(err.Error())
}

// printable is text a server may have had a hand in, without what a terminal
// or a dialog can't show.
func printable(text string) string {
	return strings.Map(func(r rune) rune {
		if r == unicode.ReplacementChar || !unicode.IsPrint(r) {
			return ' '
		}
		return r
	}, text)
}

// serverError is wrapError for a step of connecting, naming the server
// unless err already does.
func serverError(err error, client *protocol.Client, op, preposition string) error {
	if transport, ok := errors.AsType[*protocol.TransportError](err); ok && transport.Explanation != "" {
		return wrapError(err, op)
	}
	return wrapError(err, op+" "+preposition+" "+protocol.ServerName(client.BaseURL()))
}

// connectError is the driver's error for err, a failure to discover the
// server. An explanation names the server itself.
func connectError(err error, client *protocol.Client) error {
	transport, ok := errors.AsType[*protocol.TransportError](err)
	if ok && transport.Explanation != "" || protocol.HasCode(err, protocol.CodeClientHTTPError) {
		return wrapError(err, "")
	}
	return wrapError(err, "connecting to "+protocol.ServerName(client.BaseURL()))
}
