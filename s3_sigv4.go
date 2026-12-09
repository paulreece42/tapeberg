// AWS Signature Version 4: parse the Authorization header, rebuild the
// canonical request from the live http.Request, and verify the signature.

package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
)

// parseSigV4 parses the SigV4 Authorization header. Clients differ in
// spacing: awscli writes "Credential=..., SignedHeaders=..." (comma +
// space) while s3cmd packs it into one whitespace-free token — so split
// on commas and trim, never on whitespace.
func parseSigV4(h string) (*s3Auth, bool) {
	if !strings.HasPrefix(h, "AWS4-HMAC-SHA256 ") {
		return nil, false
	}
	fields := make(map[string]string)
	for _, part := range strings.Split(strings.TrimPrefix(h, "AWS4-HMAC-SHA256 "), ",") {
		if k, v, ok := strings.Cut(strings.TrimSpace(part), "="); ok {
			fields[strings.TrimSpace(k)] = v
		}
	}
	cred := strings.Split(fields["Credential"], "/")
	if len(cred) != 5 || fields["SignedHeaders"] == "" || fields["Signature"] == "" {
		return nil, false
	}
	return &s3Auth{
		accessKey: cred[0], date: cred[1], region: cred[2], service: cred[3],
		signed:    strings.Split(fields["SignedHeaders"], ";"),
		signature: fields["Signature"],
	}, true
}

func hmacSHA256(key []byte, s string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(s))
	return h.Sum(nil)
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// awsURIEncode implements the S3 flavor of RFC 3986 percent-encoding.
func awsURIEncode(s string, isPath bool) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9',
			c == '-', c == '.', c == '_', c == '~':
			b.WriteByte(c)
		case isPath && c == '/':
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// canonicalQuery rebuilds the query string per SigV4 rules.
func canonicalQuery(raw string) string {
	if raw == "" {
		return ""
	}
	type kv struct{ k, v string }
	var pairs []kv
	for _, p := range strings.Split(raw, "&") {
		k, v, _ := strings.Cut(p, "=")
		dk, e1 := urlUnescape(k)
		dv, e2 := urlUnescape(v)
		if e1 != nil {
			dk = k
		}
		if e2 != nil {
			dv = v
		}
		pairs = append(pairs, kv{awsURIEncode(dk, false), awsURIEncode(dv, false)})
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})
	parts := make([]string, len(pairs))
	for i, p := range pairs {
		parts[i] = p.k + "=" + p.v
	}
	return strings.Join(parts, "&")
}

// canonicalRequest assembles the SigV4 canonical request from a live
// http.Request. Payload integrity is taken from the client-declared
// x-amz-content-sha256 (standard practice for streamed bodies).
func canonicalRequest(r *http.Request) (string, string) {
	payloadHash := r.Header.Get("x-amz-content-sha256")
	if payloadHash == "" {
		payloadHash = "UNSIGNED-PAYLOAD"
	}
	headers := map[string]string{"host": r.Host}
	for name, vals := range r.Header {
		lower := strings.ToLower(name)
		// request line forms arrive as "X-Amz-Date"; map canonical names
		headers[lower] = strings.Join(vals, ",")
	}
	signed := make([]string, 0, len(headers))
	for h := range headers {
		signed = append(signed, h)
	}
	sort.Strings(signed)
	var ch strings.Builder
	for _, h := range signed {
		v := strings.TrimSpace(headers[h])
		v = strings.Join(strings.Fields(v), " ")
		ch.WriteString(h)
		ch.WriteString(":")
		ch.WriteString(v)
		ch.WriteString("\n")
	}
	signedList := strings.Join(signed, ";")
	return strings.Join([]string{
		r.Method,
		// The canonical URI is the RAW WIRE path exactly as the client
		// sent it (issue #65): re-encoding the decoded path mangles the
		// signature whenever a client's escaping differs from ours, and
		// "a%2Fb" decoded to "a/b" made the signature cover a path the
		// client never signed.
		r.URL.EscapedPath(),
		canonicalQuery(r.URL.RawQuery),
		ch.String(),
		signedList,
		payloadHash,
	}, "\n"), payloadHash
}

// verifySigV4 checks the Authorization header against the configured
// authenticator (builtin DB users by default; the resolved user's
// secret signs the request). Auth is pluggable: LDAP and AD will
// implement the same interface.
func (s *s3srv) verifySigV4(r *http.Request) (AuthUser, error) {
	if !s.auth.Enabled() {
		return AuthUser{UserID: "anonymous", IsAdmin: true}, nil // unsigned dev mode
	}
	auth, ok := parseSigV4(r.Header.Get("Authorization"))
	if !ok {
		return AuthUser{}, errS3("AccessDenied", "missing AWS SigV4 Authorization header", http.StatusForbidden)
	}
	secret, user, aerr := s.auth.LookupSecret(auth.accessKey)
	if errors.Is(aerr, ErrUnknownAccessKey) {
		return AuthUser{}, errS3("InvalidAccessKeyId", "unknown access key", http.StatusForbidden)
	}
	if aerr != nil {
		return AuthUser{}, aerr
	}
	if user.Suspended {
		return AuthUser{}, errS3("AccessDenied", "user "+user.UserID+" is suspended", http.StatusForbidden)
	}
	if auth.service != "s3" {
		return AuthUser{}, errS3("AccessDenied", "credential scope is not for s3", http.StatusForbidden)
	}
	// Rebuild the canonical request using the client's signed-headers list.
	headers := map[string]string{"host": r.Host}
	for name, vals := range r.Header {
		headers[strings.ToLower(name)] = strings.Join(vals, ",")
	}
	payloadHash := r.Header.Get("x-amz-content-sha256")
	if payloadHash == "" {
		payloadHash = "UNSIGNED-PAYLOAD"
	}
	signed := append([]string(nil), auth.signed...)
	sort.Strings(signed)
	var ch strings.Builder
	for _, h := range signed {
		v := strings.TrimSpace(headers[h])
		v = strings.Join(strings.Fields(v), " ")
		ch.WriteString(h + ":" + v + "\n")
	}
	cr := strings.Join([]string{
		r.Method,
		// Raw wire path, same reason as the SigV4 builder (issue #65).
		r.URL.EscapedPath(),
		canonicalQuery(r.URL.RawQuery),
		ch.String(),
		strings.Join(signed, ";"),
		payloadHash,
	}, "\n")
	scope := strings.Join([]string{auth.date, auth.region, auth.service, "aws4_request"}, "/")
	sts := "AWS4-HMAC-SHA256\n" + r.Header.Get("x-amz-date") + "\n" + scope + "\n" + sha256Hex([]byte(cr))
	kDate := hmacSHA256([]byte("AWS4"+secret), auth.date)
	kRegion := hmacSHA256(kDate, auth.region)
	kService := hmacSHA256(kRegion, auth.service)
	kSigning := hmacSHA256(kService, "aws4_request")
	want := hex.EncodeToString(hmacSHA256(kSigning, sts))
	if subtle.ConstantTimeCompare([]byte(want), []byte(auth.signature)) != 1 {
		logf(slog.LevelDebug, "SIGV4 MISMATCH\n--- canonical request ---\n%s\n--- string to sign ---\n%s\n--- got %s want %s", cr, sts, auth.signature, want)
		return AuthUser{}, errS3("SignatureDoesNotMatch", "signature mismatch", http.StatusForbidden)
	}
	return user, nil
}
