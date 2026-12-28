// Licensed under the Apache License, Version 2.0.

package chargewire

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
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
	server := serverName(f.Server)
	if f.Page != nil {
		return a.explainPage(f, server)
	}
	technical := " [" + technicalText(f.Err) + "]"
	if f.Refusal != nil {
		return "TLS failure with " + server + ": " + f.Refusal.Detail + ". " + a.clientCertificate(f.Refusal) + technical
	}
	if f.Stage == protocol.StageAnswer {
		if f.Answered {
			return server + " sent an answer that is not a Chargewire server's" + technical
		}
		return a.notChargewire(f) + technical
	}
	if text := a.explainTLS(f, server); text != "" {
		return text + technical
	}
	if text := a.explainTimeout(f, server); text != "" {
		return text + a.via(f.Server) + technical
	}

	proxy := a.proxyFor(f.Server)
	dial, dialing := errors.AsType[*net.OpError](f.Err)
	dialing = dialing && (dial.Op == "dial" || dial.Op == "proxyconnect") || f.Stage == protocol.StageDial
	switch dns, lookup := errors.AsType[*net.DNSError](f.Err); {
	case dialing && proxy != "":
		// Go's error doesn't always say whether the proxy or the server failed.
		return "Cannot connect to " + server + ": the environment sets the proxy " + proxy + " for it, and the " +
			"connection failed. Check that the proxy is right and running, and that the server's host and port are right." +
			technical
	case lookup && dns.IsNotFound:
		return "Cannot connect to " + server + ": the host name " + f.Server.Hostname() + " was not found. Check its " +
			"spelling, and that this computer is on the network (or VPN) that knows it." + technical
	case lookup:
		return "Cannot connect to " + server + ": looking up the host name " + f.Server.Hostname() + " failed. Check " +
			"this computer's network and DNS." + technical
	case dialing && f.Answered:
		return "Cannot connect to " + server + ": nothing accepted the connection. Check that the server is still " +
			"running." + technical
	case dialing:
		return "Cannot connect to " + server + ": nothing accepted the connection. Check that the server is running, " +
			"and that the host and port are right." + technical
	case f.Answered:
		return "Connection to " + server + " failed: the connection broke before the server's answer." + technical
	case f.Server.Scheme == "http":
		return "Connection to " + server + " failed: the server did not answer an unencrypted request. If it uses TLS, " +
			a.tlsOn() + "; otherwise check the host and port." + a.via(f.Server) + technical
	case f.Stage == protocol.StageTLS:
		return "Connection to " + server + " failed: the server closed the connection instead of answering the TLS " +
			"handshake. Check the host and port; if the server is meant to run without TLS, " + a.tlsOff() +
			" (the password is then sent unencrypted)." + a.via(f.Server) + technical
	}
	return "Connection to " + server + " failed: the server did not answer as a Chargewire server does. Check the " +
		"host and port." + a.via(f.Server) + technical
}

// explainPage is an answer with an error status that isn't a Chargewire
// server's.
func (a *connectAdvice) explainPage(f *protocol.Failure, server string) string {
	said := strings.TrimSpace(f.Page.Detail)
	if f.Server.Scheme == "http" && f.Page.Status == http.StatusBadRequest && strings.Contains(strings.ToLower(said), "https") {
		// Go's, nginx's and Apache's answer to a plain request on a TLS port.
		return "Connection to " + server + " failed: the server uses TLS, and the connection is unencrypted. To use TLS, " +
			a.tlsOn() + pageText(said)
	}
	text := a.notChargewire(f)
	switch f.Page.Status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		text += " It may be a proxy whose server is not running"
	}
	return strings.TrimSuffix(text, ".") + pageText(said)
}

// pageText is what an error page said, unless it is markup.
func pageText(said string) string {
	if said == "" || strings.Contains(said, "<") {
		return ""
	}
	return ": " + printable(said)
}

func (a *connectAdvice) notChargewire(f *protocol.Failure) string {
	text := f.Server.Redacted() + " answered, but not as a Chargewire server does. Check the host and port, and any " +
		"proxy in front of the server."
	if f.RedirectedToTLS {
		text += " It redirects to https; to use TLS, " + a.tlsOn() + "."
	}
	return text
}

// explainTimeout is a wait that took too long: the driver's connect timeout,
// or Go's own for a dial or a TLS handshake. "" for anything else.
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
	waits := " (" + a.host.spelling(OptionConnectTimeout) + " sets how long the driver waits)."
	switch {
	case f.Answered && stage == protocol.StageRequest:
		return "Timed out waiting for the server's response from " + server + "."
	case f.Answered:
		return "Timed out connecting to " + server + ". Check that the server is still running."
	case stage == protocol.StageDial:
		return "Timed out connecting to " + server + ". Check the host and port, and that no firewall is in the way" + waits
	case stage == protocol.StageTLS:
		return "Timed out connecting to " + server + ": it accepted the connection and did not answer the TLS handshake. " +
			"Check that the host and port are the server's" + waits
	}
	return "Timed out waiting for the server's response from " + server + ". Check that the host and port are the server's" + waits
}

// explainTLS says what is wrong with a TLS handshake, or "" when f isn't a
// TLS failure.
func (a *connectAdvice) explainTLS(f *protocol.Failure, server string) string {
	if protocol.SpeaksPlainHTTP(f.Err) {
		// Only the TLS hello was sent: no request and no credential reached
		// the server. The driver never falls back to plain HTTP by itself.
		off := a.tlsOff()
		return "The server at " + hostPort(f.Server) + " speaks plain HTTP, not TLS. " + strings.ToUpper(off[:1]) + off[1:] +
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
	if _, ok := errors.AsType[x509.HostnameError](f.Err); ok {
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
		return failure + a.untrusted()
	}
	if _, ok := errors.AsType[tls.RecordHeaderError](f.Err); ok {
		return failure + "the server's answer is not TLS. Check the host and port."
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](f.Err); ok {
		return failure + "the server's certificate could not be verified."
	}
	if alert, ok := protocol.TLSAlert(f.Err); ok {
		const badCertificate, unknownCA = 42, 48
		if a.tls.clientCert != "" && alert >= badCertificate && alert <= unknownCA {
			return failure + "the server refused the client certificate (" + a.host.spelling(OptionTLSClientCert) + ")."
		}
		return failure + "the server refused the handshake."
	}
	return ""
}

func (a *connectAdvice) untrusted() string {
	option := a.host.spelling(OptionTLSRootCerts)
	fix := "set " + option + " to the CA certificate that signed it, in PEM form (for a self-signed certificate, the " +
		"certificate itself)."
	if a.tls.rootCerts != "" {
		return "the server's certificate is not trusted: " + option + " does not have the CA certificate that signed it. " +
			"If you trust this server, " + fix
	}
	return "the server's certificate is not trusted. If the server uses a private CA or a self-signed certificate, " + fix
}

// clientCertificate is what to do after the server refused the TLS handshake
// for the client's certificate.
func (a *connectAdvice) clientCertificate(refusal *protocol.Problem) string {
	options := a.host.spelling(OptionTLSClientCert) + " and " + a.host.spelling(OptionTLSClientKey)
	if refusal.Code == protocol.CodeCertificateRequired && a.tls.clientCert == "" {
		return "Set " + options + "."
	}
	return "Check " + options + "."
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
func (a *connectAdvice) proxyFor(server *url.URL) string {
	if a.proxy == nil {
		return ""
	}
	proxy, err := a.proxy(&http.Request{URL: server})
	if err != nil || proxy == nil {
		return ""
	}
	return proxy.Host
}

func (a *connectAdvice) via(server *url.URL) string {
	if proxy := a.proxyFor(server); proxy != "" {
		return " The environment sets the proxy " + proxy + " for it."
	}
	return ""
}

// serverName is a server as messages name it: scheme, host and port.
func serverName(base *url.URL) string { return base.Scheme + "://" + hostPort(base) }

func hostPort(base *url.URL) string {
	port := base.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[base.Scheme]
	}
	return net.JoinHostPort(base.Hostname(), port)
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
	return wrapError(err, op+" "+preposition+" "+serverName(client.BaseURL()))
}

// connectError is the driver's error for err, a failure to discover the
// server. An explanation names the server itself.
func connectError(err error, base *url.URL) error {
	transport, ok := errors.AsType[*protocol.TransportError](err)
	if ok && transport.Explanation != "" || protocol.HasCode(err, protocol.CodeClientHTTPError) {
		return wrapError(err, "")
	}
	return wrapError(err, fmt.Sprintf("connecting to %s", base.Redacted()))
}
