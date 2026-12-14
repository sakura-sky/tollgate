# Egress proxy test certificates

A throwaway certificate authority and one leaf certificate for the unit tests
that run a TLS proxy on loopback (`providers.egress_proxy` with an `https://`
proxy URL).

- `ca.pem`: EC P-256 CA, valid until 2126. Its critical `nameConstraints`
  permit only `DNS:localhost` (and so its subdomains, all reserved for loopback)
  and `IP:127.0.0.1/32`; `basicConstraints` is `CA:TRUE, pathlen:0`.
- `localhost.pem`: leaf for `DNS:localhost` and `IP:127.0.0.1`, `CA:FALSE`,
  extended key usage `serverAuth`, signed by `ca.pem`.
- `localhost-key.pem`: the leaf's private key (PKCS #8).

The leaf key is deliberately public test material. The CA's name constraints
limit it to `localhost` and `127.0.0.1`, and the CA key was destroyed.

The tests trust `ca.pem` only in a child test process, through
`SSL_CERT_FILE` set on that child alone.
