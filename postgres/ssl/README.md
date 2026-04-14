# PostgreSQL SSL Certificates

This directory holds TLS certificates used by the PostgreSQL container. The files are gitignored and must be generated locally before starting the stack.

## Required files

| File | Purpose |
|------|---------|
| `ca.crt` | Certificate Authority (CA) certificate |
| `server.crt` | Server certificate, signed by the CA |
| `server.key` | Server private key (must be chmod 600, owned by the postgres user in the container) |
| `client.crt` | Client certificate, signed by the CA |
| `client.key` | Client private key |

## Generating self-signed certificates for development

Run the following commands from this directory. They create a local CA and issue both a server certificate and a client certificate signed by that CA.

```bash
# 1. Generate the CA private key and self-signed CA certificate (valid 10 years)
openssl genrsa -out ca.key 4096
openssl req -new -x509 -days 3650 -key ca.key \
  -subj "/CN=dev-ca" \
  -out ca.crt

# 2. Generate the server private key and a certificate signing request (CSR)
openssl genrsa -out server.key 4096
openssl req -new -key server.key \
  -subj "/CN=postgres" \
  -out server.csr

# 3. Sign the server CSR with the CA (valid 1 year)
openssl x509 -req -days 365 \
  -in server.csr \
  -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt

# 4. Generate the client private key and CSR
openssl genrsa -out client.key 4096
openssl req -new -key client.key \
  -subj "/CN=writer" \
  -out client.csr

# 5. Sign the client CSR with the CA (valid 1 year)
openssl x509 -req -days 365 \
  -in client.csr \
  -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out client.crt

# 6. Set correct permissions on the server key
chmod 600 server.key

# 7. Clean up CSRs and the CA key (keep ca.crt for client verification)
rm -f server.csr client.csr ca.srl
```

After generation, the server key must be owned by the `postgres` user inside the container. If you mount this directory as a volume, add the following to your `docker-compose.yml` service or entrypoint to fix ownership at container start:

```bash
chown postgres:postgres /var/lib/postgresql/ssl/server.key
chmod 600 /var/lib/postgresql/ssl/server.key
```

## Notes

- All certificate and key files in this directory are gitignored (see `.gitignore`). Never commit private keys or certificates to version control.
- `server.key` **must** be chmod 600 and owned by the `postgres` user in the container; PostgreSQL will refuse to start SSL if the permissions are too permissive.
- For production, replace the self-signed certificates with certificates issued by a trusted CA (e.g., Let's Encrypt or your organisation's internal PKI).
