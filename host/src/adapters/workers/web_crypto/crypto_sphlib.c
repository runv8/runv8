#include <limits.h>
#include <stddef.h>
#include <stdlib.h>

#include "sph_sha1.h"
#include "sph_sha2.h"

struct digest_algorithm {
    size_t output_bytes;
    void (*init)(void *);
    void (*update)(void *, const void *, size_t);
    void (*addbits_and_close)(void *, unsigned, unsigned, void *);
};

static const struct digest_algorithm algorithms[] = {
    { SPH_SIZE_sha1 / CHAR_BIT, sph_sha1_init, sph_sha1, sph_sha1_addbits_and_close },
    { SPH_SIZE_sha256 / CHAR_BIT, sph_sha256_init, sph_sha256, sph_sha256_addbits_and_close },
    { SPH_SIZE_sha384 / CHAR_BIT, sph_sha384_init, sph_sha384, sph_sha384_addbits_and_close },
    { SPH_SIZE_sha512 / CHAR_BIT, sph_sha512_init, sph_sha512, sph_sha512_addbits_and_close },
};

struct digest_context {
    const struct digest_algorithm *algorithm;
    // The union supplies the alignment of each possible library context.
    union {
        sph_sha1_context sha1;
        sph_sha256_context sha256;
        sph_sha384_context sha384;
        sph_sha512_context sha512;
    } state;
};

void *runv8_sph_digest_new(size_t output_bytes) {
    for (size_t i = 0; i < sizeof(algorithms) / sizeof(algorithms[0]); i++) {
        const struct digest_algorithm *algorithm = &algorithms[i];
        if (algorithm->output_bytes == output_bytes) {
            struct digest_context *context = malloc(sizeof(*context));
            if (context == NULL) {
                return NULL;
            }
            context->algorithm = algorithm;
            algorithm->init(&context->state);
            return context;
        }
    }
    return NULL;
}

void runv8_sph_digest_update(void *state, const unsigned char *data, size_t length) {
    struct digest_context *context = state;
    context->algorithm->update(&context->state, data, length);
}

int runv8_sph_digest_finish(void *state, unsigned last, unsigned bits,
                           unsigned char *output, size_t output_bytes) {
    struct digest_context *context = state;
    if (bits == 0 || bits >= CHAR_BIT || output_bytes != context->algorithm->output_bytes) {
        return 0;
    }
    context->algorithm->addbits_and_close(&context->state, last, bits, output);
    return 1;
}

void runv8_sph_digest_free(void *state) {
    free(state);
}
