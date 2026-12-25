// Test-only identity. No fixture private keys on disk or in source control.
#include <openssl/pem.h>
#include <openssl/x509v3.h>
#include <string.h>

int otpz_test_identity(char *cert, char *key, size_t capacity) {
    EVP_PKEY *pk = EVP_PKEY_Q_keygen(NULL, NULL, "EC", "P-256");
    X509 *x = X509_new();
    X509_NAME *subject = X509_NAME_new();
    BIO *c = BIO_new(BIO_s_mem()), *k = BIO_new(BIO_s_mem());
    X509_EXTENSION *san = X509V3_EXT_conf_nid(NULL, NULL, NID_subject_alt_name, "DNS:loop.test");
    int ok = subject && pk && x && c && k && san && X509_set_version(x, 2) &&
        ASN1_INTEGER_set(X509_get_serialNumber(x), 1) &&
        X509_gmtime_adj(X509_getm_notBefore(x), -60) && X509_gmtime_adj(X509_getm_notAfter(x), 600) &&
        X509_set_pubkey(x, pk) && X509_add_ext(x, san, -1) &&
        X509_NAME_add_entry_by_txt(subject, "CN", MBSTRING_ASC,
                                   (const unsigned char *)"loop.test", -1, -1, 0) &&
        X509_set_subject_name(x, subject) && X509_set_issuer_name(x, subject) && X509_sign(x, pk, EVP_sha256()) &&
        PEM_write_bio_X509(c, x) && PEM_write_bio_PrivateKey(k, pk, NULL, NULL, 0, NULL, NULL);
    if (ok) {
        char *a, *b;
        size_t n = BIO_get_mem_data(c, &a), m = BIO_get_mem_data(k, &b);
        ok = n < capacity && m < capacity;
        if (ok) {
            memcpy(cert, a, n);
            memcpy(key, b, m);
            cert[n] = key[m] = 0;
        }
    }
    X509_EXTENSION_free(san);
    X509_NAME_free(subject);
    X509_free(x);
    EVP_PKEY_free(pk);
    BIO_free(c);
    BIO_free(k);
    return ok;
}
