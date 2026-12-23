/* shmipc C ABI, for C / cgo / Java FFM / P/Invoke / Rust FFI / ctypes */
#ifndef SHMIPC_C_H
#define SHMIPC_C_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
typedef struct shmipc_channel shmipc_channel;
enum { SHMIPC_OK = 0, SHMIPC_TIMEOUT = 1, SHMIPC_CLOSED = 2, SHMIPC_ERROR = -1 };
enum { SHMIPC_PRODUCER = 0, SHMIPC_CONSUMER = 1, SHMIPC_SHARED_PRODUCER = 2 };

const char* shmipc_last_error(void);                        /* last error on this thread */
int shmipc_create(const char* name, uint64_t capacity);     /* 1 created, 0 already there, -1 error */
int shmipc_unlink(const char* name);                        /* 1 removed, 0 nothing removed, -1 error */
shmipc_channel* shmipc_open(const char* name, int role);    /* NULL on failure */
void shmipc_close(shmipc_channel*);
/* timeout_us: <0 forever, 0 don't block. one handle = one thread at a time, please (・_・;) */
int shmipc_reserve(shmipc_channel*, uint64_t len, int64_t timeout_us, uint8_t** out);
int shmipc_commit(shmipc_channel*, uint64_t len, uint32_t tag);
int shmipc_abort(shmipc_channel*);
int shmipc_peek(shmipc_channel*, int64_t timeout_us, const uint8_t** data, uint32_t* len, uint32_t* tag);
int shmipc_release(shmipc_channel*);
#ifdef __cplusplus
}
#endif
#endif
