package download

import (
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// ErrNoTrustStore means TLS failed because this machine holds no root
// certificates at all, rather than because the source presented a bad one.
//
// Nothing here compiles a CA bundle in. A root list baked into a binary is a
// trust decision taken on the adopter's behalf, it is frozen at the version we
// shipped, and no revocation ever reaches it. So the platform's store is the
// only store, and a machine without one is told so instead of being connected
// anyway.
//
// Deliberately not Permanent: an empty trust store is a property of the machine,
// not of the job. The operator installs a bundle and the next sweep resumes, and
// on a shared store a machine that has one can adopt the job untouched.
var ErrNoTrustStore = errors.New("download: no TLS trust store on this machine")

// do sends hreq, asking reach about every host including each redirect. A
// redirect to a host that is neither the first request's host nor one of its
// subdomains goes without any header the caller supplied: net/http strips only
// Authorization, Cookie and WWW-Authenticate there, and a credential applied as
// another header must not follow the source to a host it was not applied for.
// A request carrying a credential applies it again for every redirect host,
// same origin only, and the credential's own hosts decide [DL-K2]. A
// credentialed request goes only over https, and a redirect to any other
// origin, an http hop included, goes without the credential [DL-K5].
func (h HTTP) do(hreq *http.Request, reach Reach, supplied map[string]string) (*http.Response, error) {
	// A runner with an egress policy checks the scheme of the source and of
	// every redirect hop [DL-G1, DL-G3], and its names at every hop of a
	// request sent without a Reach of its own, such as a range probe [DL-G6].
	egress, guarded := egressOf(hreq.Context())
	if reach == nil && guarded {
		reach = egress.egress.Name
	}
	if err := reach.checkURL(hreq.URL); err != nil {
		return nil, err
	}
	if guarded {
		if err := egress.egress.SchemeAllowed(hreq.URL, egress.digestBound); err != nil {
			return nil, err
		}
	}
	hop := credentialHops(hreq.Context())
	credentialNames := map[string]bool{}
	bound := origin(hreq.URL)
	if hop != nil {
		if !CredentialTransport(hreq.URL) {
			return nil, CredentialRefusal(hop.name, OutcomeInsecureTransport)
		}
		if hop.refreshInitial != nil && hop.initialSent {
			for _, name := range hop.applied {
				hreq.Header.Del(name)
			}
			applied, err := hop.refreshInitial(hreq.URL.Hostname())
			if err != nil {
				return nil, err
			}
			hop.applied = nil
			for name, value := range applied {
				hreq.Header.Set(name, value)
				hop.applied = append(hop.applied, name)
			}
		}
		hop.initialSent = true
		for _, name := range hop.applied {
			credentialNames[name] = true
		}
	}
	c := *h.client()
	// Every hop waits at its host's gate and holds one of its host's
	// connection slots [DL-R48, DL-R49].
	// A hop carrying the credential is held by that credential's 429, and
	// any other hop as an anonymous request [DL-R53].
	c.Transport = hostLimited{next: c.Transport, identity: func(req *http.Request) credentialIdentity {
		if hop == nil {
			return credentialIdentity{}
		}
		for name := range credentialNames {
			if req.Header.Get(name) != "" {
				return hop.identity
			}
		}
		return credentialIdentity{}
	}}
	next := c.CheckRedirect
	c.CheckRedirect = func(to *http.Request, via []*http.Request) error {
		if err := reach.checkURL(to.URL); err != nil {
			return err
		}
		if guarded && len(via) > 0 {
			if err := egress.egress.redirectAllowed(via[len(via)-1].URL, to.URL, egress.digestBound); err != nil {
				return err
			}
		}
		if len(via) > 0 && !sameOrSubdomain(to.URL.Hostname(), via[0].URL.Hostname()) {
			for name := range supplied {
				to.Header.Del(name)
			}
		}
		if hop != nil {
			// Go copies the first request's headers again on every redirect, so
			// every name a credential ever used is deleted on every hop, not only
			// the names applied on the hop before.
			for name := range credentialNames {
				to.Header.Del(name)
			}
			// A hop to another origin goes without the credential, as curl
			// without --location-trusted and browsers drop Authorization; an
			// http hop is another origin [DL-K5].
			if CredentialTransport(to.URL) && origin(to.URL) == bound {
				applied, err := hop.apply(to.URL.Hostname())
				if err != nil {
					return err
				}
				for name, value := range applied {
					to.Header.Set(name, value)
					credentialNames[name] = true
				}
			}
		}
		if next != nil {
			return next(to, via)
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}
	resp, err := c.Do(hreq)
	if err == nil {
		return resp, nil
	}
	var unknown x509.UnknownAuthorityError
	if errors.As(err, &unknown) && rootsEmpty(x509.SystemCertPool()) {
		return nil, noTrustStore(err)
	}
	return nil, err
}

func sameOrSubdomain(host, origin string) bool {
	host, origin = strings.ToLower(host), strings.ToLower(origin)
	return host == origin || strings.HasSuffix(host, "."+origin)
}

func noTrustStore(cause error) error {
	return fmt.Errorf("%w: install the platform's CA bundle, or point SSL_CERT_FILE at one: %w", ErrNoTrustStore, cause)
}

// rootsEmpty separates a machine with no roots from one whose roots live inside
// a platform verifier. Windows and macOS answer with a pool that holds no
// certificates and defers to the OS; only a pool that holds none AND defers to
// nothing compares equal to a fresh one, and that is the scratch container.
func rootsEmpty(roots *x509.CertPool, err error) bool {
	return err != nil || roots.Equal(x509.NewCertPool())
}
