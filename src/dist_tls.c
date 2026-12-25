// Optional OpenSSL backend. Only the handshake runs on a blocking descriptor.
// Serialize SSL calls, never poll under the lock: a reader waiting for data
// must not prevent a concurrent sender from making progress.
#include <openssl/ssl.h>
#include <openssl/err.h>
#include <openssl/x509v3.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <stdlib.h>

typedef struct {
    SSL *ssl;
    pthread_mutex_t mutex;
    int fd;
} Session;

void otpz_tls_free(Session *s) {
    SSL_free(s->ssl);
    pthread_mutex_destroy(&s->mutex);
    free(s);
}

// A single trust anchor and a leaf followed by optional intermediates.
// All PEM buffers are borrowed; callers can use an in-memory credential store.
static int identity(SSL_CTX *ctx, const char *ca, const char *chain, const char *key) {
    BIO *roots = BIO_new_mem_buf(ca, -1);
    BIO *certs = BIO_new_mem_buf(chain, -1);
    BIO *keys = BIO_new_mem_buf(key, -1);
    X509 *root = roots ? PEM_read_bio_X509(roots, NULL, NULL, NULL) : NULL;
    X509 *leaf = certs ? PEM_read_bio_X509(certs, NULL, NULL, NULL) : NULL;
    EVP_PKEY *pk = keys ? PEM_read_bio_PrivateKey(keys, NULL, NULL, "") : NULL;
    int ok = root && leaf && pk &&
        X509_STORE_add_cert(SSL_CTX_get_cert_store(ctx), root) == 1 &&
        SSL_CTX_use_certificate(ctx, leaf) == 1 && SSL_CTX_use_PrivateKey(ctx, pk) == 1;
    while (ok && BIO_ctrl_pending(certs)) {
        X509 *issuer = PEM_read_bio_X509(certs, NULL, NULL, NULL);
        if (!issuer) break;
        ok = SSL_CTX_add1_chain_cert(ctx, issuer) == 1;
        X509_free(issuer);
    }
    EVP_PKEY_free(pk);
    X509_free(root);
    X509_free(leaf);
    BIO_free(roots);
    BIO_free(certs);
    BIO_free(keys);
    return ok;
}

Session *otpz_tls_open(int fd, int client, const char *ca, const char *cert,
                       const char *key, const char *expected_dns) {
    SSL_CTX *ctx = SSL_CTX_new(TLS_method());
    if (!ctx) return NULL;
    SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, NULL);
    if (!identity(ctx, ca, cert, key) || !SSL_CTX_set_min_proto_version(ctx, TLS1_3_VERSION) ||
        SSL_CTX_check_private_key(ctx) != 1) {
        SSL_CTX_free(ctx);
        return NULL;
    }
    SSL *ssl = SSL_new(ctx);
    SSL_CTX_free(ctx);
    if (!ssl) return NULL;
    SSL_set_hostflags(ssl, X509_CHECK_FLAG_NO_WILDCARDS | X509_CHECK_FLAG_NEVER_CHECK_SUBJECT);
    ERR_clear_error();
    int flags = fcntl(fd, F_GETFL);
    if (!*expected_dns || flags < 0 || !X509_VERIFY_PARAM_set1_host(SSL_get0_param(ssl), expected_dns, 0) ||
        !SSL_set_fd(ssl, fd) || (client ? SSL_connect(ssl) : SSL_accept(ssl)) != 1 ||
        SSL_get_verify_result(ssl) != X509_V_OK ||
        fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        SSL_free(ssl);
        return NULL;
    }
    Session *s = calloc(1, sizeof(*s));
    if (!s || pthread_mutex_init(&s->mutex, NULL)) {
        SSL_free(ssl);
        free(s);
        return NULL;
    }
    s->ssl = ssl;
    s->fd = fd;
    return s;
}

// OpenSSL requires retrying a WANT_WRITE with exactly the same buffer.
int otpz_tls_transfer(Session *s, int writing, unsigned char *data, size_t size) {
    while (size) {
        size_t n = 0;
        pthread_mutex_lock(&s->mutex);
        ERR_clear_error();
        int ok = writing ? SSL_write_ex(s->ssl, data, size, &n)
                         : SSL_read_ex(s->ssl, data, size, &n);
        int err = ok ? SSL_ERROR_NONE : SSL_get_error(s->ssl, ok);
        pthread_mutex_unlock(&s->mutex);
        if (ok) {
            data += n;
            size -= n;
            continue;
        }
        if (err != SSL_ERROR_WANT_READ && err != SSL_ERROR_WANT_WRITE) return 0;
        struct pollfd p = {s->fd, err == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT, 0};
        int rc;
        do { rc = poll(&p, 1, -1); } while (rc < 0 && errno == EINTR);
        if (rc < 0 || (p.revents & (POLLERR | POLLHUP | POLLNVAL))) return 0;
    }
    return 1;
}
