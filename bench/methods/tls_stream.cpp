// Domain: verification
#include "tls_stream.hpp"

#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <algorithm>

namespace bench {

namespace {

// その場で作る自己署名の証明書。相手の照合は、速さを見る目的には要らないので行わない
void use_throwaway_key(SSL_CTX* context) {
    EVP_PKEY* key = EVP_PKEY_Q_keygen(nullptr, nullptr, "ED25519");
    X509* certificate = X509_new();
    ASN1_INTEGER_set(X509_get_serialNumber(certificate), 1);
    X509_gmtime_adj(X509_getm_notBefore(certificate), -60);
    X509_gmtime_adj(X509_getm_notAfter(certificate), 3600);
    X509_set_pubkey(certificate, key);
    X509_sign(certificate, key, nullptr);
    SSL_CTX_use_certificate(context, certificate);
    SSL_CTX_use_PrivateKey(context, key);
    X509_free(certificate);
    EVP_PKEY_free(key);
}

class TlsEndpoint final : public Endpoint {
public:
    TlsEndpoint(std::unique_ptr<Endpoint> inner, const Setup& setup)
        : inner_(std::move(inner)), wire_(256 * 1024), stuck_(setup.channels) {
        context_ = SSL_CTX_new(setup.server ? TLS_server_method() : TLS_client_method());
        SSL_CTX_set_min_proto_version(context_, TLS1_3_VERSION);
        SSL_CTX_set_num_tickets(context_, 0);
        use_throwaway_key(context_);
        SSL_CTX_set_verify(context_, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT,
                           [](int, X509_STORE_CTX*) { return 1; });
        for (std::size_t i = 0; i < setup.channels; ++i) {
            SSL* ssl = SSL_new(context_);
            SSL_set_bio(ssl, BIO_new(BIO_s_mem()), BIO_new(BIO_s_mem()));
            if (setup.server)
                SSL_set_accept_state(ssl);
            else
                SSL_set_connect_state(ssl);
            streams_.push_back(ssl);
        }
        for (std::size_t i = 0; i < setup.channels; ++i) handshake(i);
    }
    ~TlsEndpoint() override {
        for (SSL* ssl : streams_) SSL_free(ssl);
        SSL_CTX_free(context_);
    }
    void send(std::size_t channel, const char* data, std::size_t size) override {
        while (size > 0) {
            const std::size_t count = std::min<std::size_t>(size, 64 * 1024);
            if (SSL_write(streams_[channel], data, static_cast<int>(count)) <= 0) fail("SSL_write");
            flush(channel);
            data += count;
            size -= count;
        }
    }
    std::size_t receive(std::size_t channel, char* out, std::size_t capacity) override {
        const int limit = static_cast<int>(std::min<std::size_t>(capacity, 1 << 30));
        stuck_[channel] = 1; // 読み切った後に残るのは、レコードの途中だけ
        int count = SSL_read(streams_[channel], out, limit);
        if (count > 0) return static_cast<std::size_t>(count);
        if (!fill(channel)) return 0;
        count = SSL_read(streams_[channel], out, limit);
        return count > 0 ? static_cast<std::size_t>(count) : 0;
    }
    // ハンドシェイクの最後と一緒に届いた分は、もう手元にある
    void wait(std::vector<std::size_t>& ready) override {
        ready.clear();
        for (std::size_t i = 0; i < streams_.size(); ++i) {
            if (BIO_ctrl_pending(SSL_get_rbio(streams_[i])) > 0 && !stuck_[i]) ready.push_back(i);
        }
        if (ready.empty()) inner_->wait(ready);
    }
    bool closed(std::size_t channel) const override { return inner_->closed(channel); }

private:
    void flush(std::size_t channel) {
        char* bytes = nullptr;
        BIO* out = SSL_get_wbio(streams_[channel]);
        const long size = BIO_get_mem_data(out, &bytes);
        if (size > 0) inner_->send(channel, bytes, static_cast<std::size_t>(size));
        (void)BIO_reset(out);
    }
    bool fill(std::size_t channel) {
        const std::size_t count = inner_->receive(channel, wire_.data(), wire_.size());
        if (count == 0) return false;
        BIO_write(SSL_get_rbio(streams_[channel]), wire_.data(), static_cast<int>(count));
        return true;
    }
    void handshake(std::size_t channel) {
        std::vector<std::size_t> ready;
        for (int result = 0; (result = SSL_do_handshake(streams_[channel])) != 1;) {
            const int error = SSL_get_error(streams_[channel], result);
            flush(channel);
            if (error != SSL_ERROR_WANT_READ) {
                ERR_print_errors_fp(stderr);
                fail("handshake");
            }
            if (inner_->closed(channel)) fail("handshake");
            if (!fill(channel)) inner_->wait(ready);
        }
        flush(channel);
    }

    std::unique_ptr<Endpoint> inner_;
    std::vector<char> wire_;
    std::vector<char> stuck_;
    SSL_CTX* context_ = nullptr;
    std::vector<SSL*> streams_;
};

} // namespace

std::unique_ptr<Endpoint> wrap_tls(std::unique_ptr<Endpoint> inner, const Setup& setup) {
    return std::make_unique<TlsEndpoint>(std::move(inner), setup);
}

} // namespace bench
