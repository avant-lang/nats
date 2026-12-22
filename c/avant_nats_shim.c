#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif
#include <nats/nats.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static _Thread_local char g_last_err[256];
static _Thread_local int32_t g_last_is_timeout = 0;

static void set_err_str(const char *src) {
    if (!src || !src[0]) src = "unknown nats error";
    size_t n = strlen(src);
    if (n >= sizeof(g_last_err)) n = sizeof(g_last_err) - 1;
    memcpy(g_last_err, src, n);
    g_last_err[n] = '\0';
}

static void set_err(natsStatus s) {
    g_last_is_timeout = (s == NATS_TIMEOUT) ? 1 : 0;
    set_err_str(natsStatus_GetText(s));
}

static void set_closed_err(void) {
    g_last_is_timeout = 0;
    set_err_str("connection closed");
}

const char *avant_nats_last_err(void) {
    return g_last_err;
}

int32_t avant_nats_last_is_timeout(void) {
    return g_last_is_timeout;
}

static int64_t clamp_timeout_ms(int64_t ms) {
    return ms > 3153600000000LL ? 3153600000000LL : ms;
}

typedef struct {
    natsConnection *nc;
    _Atomic int refcount;
    _Atomic int closed;
} AvantNatsConn;

typedef struct {
    pthread_mutex_t mu;
    natsSubscription *sub;
    AvantNatsConn *conn;
    int refcount;
    int closed;
} AvantNatsSub;

typedef struct {
    int64_t id;
    AvantNatsConn *conn;
} ConnSlot;

static pthread_rwlock_t g_conns_rw = PTHREAD_RWLOCK_INITIALIZER;
static ConnSlot *g_conns = NULL;
static size_t g_conns_cap = 0;
static int64_t g_next_conn_id = 1;

static void conn_release(AvantNatsConn *h) {
    if (!h) return;
    if (atomic_fetch_sub_explicit(&h->refcount, 1, memory_order_acq_rel) == 1) {
        natsConnection *nc = h->nc;
        h->nc = NULL;
        if (nc) natsConnection_Destroy(nc);
        free(h);
    }
}

static int64_t conn_table_insert(AvantNatsConn *h) {
    pthread_rwlock_wrlock(&g_conns_rw);
    size_t slot = g_conns_cap;
    for (size_t i = 0; i < g_conns_cap; i++) {
        if (g_conns[i].id == 0) {
            slot = i;
            break;
        }
    }
    if (slot == g_conns_cap) {
        size_t new_cap = g_conns_cap ? g_conns_cap * 2 : 16;
        ConnSlot *grown = (ConnSlot *)realloc(g_conns, new_cap * sizeof(ConnSlot));
        if (!grown) {
            pthread_rwlock_unlock(&g_conns_rw);
            return 0;
        }
        memset(grown + g_conns_cap, 0, (new_cap - g_conns_cap) * sizeof(ConnSlot));
        g_conns = grown;
        slot = g_conns_cap;
        g_conns_cap = new_cap;
    }
    int64_t id = 0;
    for (;;) {
        id = g_next_conn_id;
        g_next_conn_id = (g_next_conn_id == INT64_MAX) ? 1 : (g_next_conn_id + 1);
        int in_use = 0;
        for (size_t i = 0; i < g_conns_cap; i++) {
            if (g_conns[i].id == id) {
                in_use = 1;
                break;
            }
        }
        if (!in_use) break;
    }
    g_conns[slot].id = id;
    g_conns[slot].conn = h;
    pthread_rwlock_unlock(&g_conns_rw);
    return id;
}

static natsConnection *conn_acquire_by_id(int64_t id, AvantNatsConn **out_h) {
    *out_h = NULL;
    if (id <= 0) return NULL;
    pthread_rwlock_rdlock(&g_conns_rw);
    AvantNatsConn *h = NULL;
    for (size_t i = 0; i < g_conns_cap; i++) {
        if (g_conns[i].id == id) {
            h = g_conns[i].conn;
            break;
        }
    }
    if (!h || atomic_load_explicit(&h->closed, memory_order_acquire) || !h->nc) {
        pthread_rwlock_unlock(&g_conns_rw);
        return NULL;
    }
    atomic_fetch_add_explicit(&h->refcount, 1, memory_order_relaxed);
    natsConnection *nc = h->nc;
    pthread_rwlock_unlock(&g_conns_rw);
    *out_h = h;
    return nc;
}

static AvantNatsConn *conn_table_remove(int64_t id) {
    if (id <= 0) return NULL;
    pthread_rwlock_wrlock(&g_conns_rw);
    AvantNatsConn *h = NULL;
    for (size_t i = 0; i < g_conns_cap; i++) {
        if (g_conns[i].id == id) {
            h = g_conns[i].conn;
            g_conns[i].id = 0;
            g_conns[i].conn = NULL;
            break;
        }
    }
    pthread_rwlock_unlock(&g_conns_rw);
    return h;
}

static natsSubscription *sub_acquire(AvantNatsSub *h) {
    if (!h) return NULL;
    pthread_mutex_lock(&h->mu);
    if (h->closed || !h->sub) {
        pthread_mutex_unlock(&h->mu);
        return NULL;
    }
    h->refcount += 1;
    natsSubscription *sub = h->sub;
    pthread_mutex_unlock(&h->mu);
    return sub;
}

static void sub_release(AvantNatsSub *h) {
    if (!h) return;
    pthread_mutex_lock(&h->mu);
    h->refcount -= 1;
    int destroy = (h->refcount == 0);
    natsSubscription *sub = destroy ? h->sub : NULL;
    AvantNatsConn *conn = destroy ? h->conn : NULL;
    if (destroy) {
        h->sub = NULL;
        h->conn = NULL;
    }
    pthread_mutex_unlock(&h->mu);
    if (destroy) {
        if (sub) natsSubscription_Destroy(sub);
        if (conn) conn_release(conn);
        pthread_mutex_destroy(&h->mu);
        free(h);
    }
}

int64_t avant_nats_connect(const char *url, int64_t timeout_ms) {
    if (timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return 0;
    }
    natsOptions *opts = NULL;
    natsStatus s = natsOptions_Create(&opts);
    if (s != NATS_OK) {
        set_err(s);
        return 0;
    }
    s = natsOptions_SetURL(opts, url);
    if (s == NATS_OK && timeout_ms > 0) {
        s = natsOptions_SetTimeout(opts, clamp_timeout_ms(timeout_ms));
    }
    natsConnection *nc = NULL;
    if (s == NATS_OK) {
        s = natsConnection_Connect(&nc, opts);
    }
    natsOptions_Destroy(opts);
    if (s != NATS_OK) {
        set_err(s);
        return 0;
    }
    AvantNatsConn *h = (AvantNatsConn *)calloc(1, sizeof(AvantNatsConn));
    if (!h) {
        natsConnection_Close(nc);
        natsConnection_Destroy(nc);
        set_err(NATS_NO_MEMORY);
        return 0;
    }
    h->nc = nc;
    atomic_init(&h->refcount, 1);
    atomic_init(&h->closed, 0);
    int64_t id = conn_table_insert(h);
    if (id <= 0) {
        natsConnection_Close(nc);
        natsConnection_Destroy(nc);
        free(h);
        set_err(NATS_NO_MEMORY);
        return 0;
    }
    g_last_err[0] = '\0';
    g_last_is_timeout = 0;
    return id;
}

int32_t avant_nats_is_closed(int64_t id) {
    AvantNatsConn *h = NULL;
    natsConnection *nc = conn_acquire_by_id(id, &h);
    if (!nc) return 1;
    int closed = natsConnection_IsClosed(nc) ? 1 : 0;
    conn_release(h);
    return closed;
}

static int64_t mono_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000LL);
}

void avant_nats_close(int64_t id) {
    AvantNatsConn *h = conn_table_remove(id);
    if (!h) return;
    if (atomic_exchange_explicit(&h->closed, 1, memory_order_acq_rel)) {
        conn_release(h);
        return;
    }
    natsConnection *nc = h->nc;
    if (nc) {
        natsConnection_Close(nc);
    }
    conn_release(h);
}

int32_t avant_nats_drain(int64_t id, int64_t timeout_ms) {
    if (timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsConn *h = conn_table_remove(id);
    if (!h) {
        set_closed_err();
        return (int32_t)NATS_CONNECTION_CLOSED;
    }
    if (atomic_exchange_explicit(&h->closed, 1, memory_order_acq_rel) || !h->nc) {
        conn_release(h);
        set_closed_err();
        return (int32_t)NATS_CONNECTION_CLOSED;
    }
    natsConnection *nc = h->nc;
    int64_t wait_ms = (timeout_ms > 0) ? clamp_timeout_ms(timeout_ms) : 30000LL;
    natsStatus s = (timeout_ms > 0)
        ? natsConnection_DrainTimeout(nc, wait_ms)
        : natsConnection_Drain(nc);
    if (s == NATS_OK) {
        int64_t deadline = mono_now_ms() + wait_ms;
        while (!natsConnection_IsClosed(nc)) {
            if (mono_now_ms() >= deadline) {
                s = NATS_TIMEOUT;
                break;
            }
            struct timespec ts = { 0, 1000000L }; /* 1ms */
            nanosleep(&ts, NULL);
        }
    }
    conn_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

static int nats_token_ok(const char *s, int allow_wildcards) {
    if (!s || !s[0]) return 0;
    for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
        if (*p <= 0x20 || *p == 0x7f) return 0;
        if (!allow_wildcards && (*p == '*' || *p == '>')) return 0;
    }
    return 1;
}

int32_t avant_nats_publish(int64_t id, const char *subject, const char *data, int64_t len) {
    if (id <= 0 || !nats_token_ok(subject, 0) || len < 0 || len > 2147483647LL) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsConn *h = NULL;
    natsConnection *nc = conn_acquire_by_id(id, &h);
    if (!nc) {
        set_closed_err();
        return (int32_t)NATS_CONNECTION_CLOSED;
    }
    natsStatus s = natsConnection_Publish(nc, subject, data, (int)len);
    conn_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

int32_t avant_nats_publish_request(int64_t id, const char *subject, const char *reply, const char *data, int64_t len) {
    if (id <= 0 || !nats_token_ok(subject, 0) || (reply && reply[0] && !nats_token_ok(reply, 0)) || len < 0 || len > 2147483647LL) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsConn *h = NULL;
    natsConnection *nc = conn_acquire_by_id(id, &h);
    if (!nc) {
        set_closed_err();
        return (int32_t)NATS_CONNECTION_CLOSED;
    }
    natsStatus s = natsConnection_PublishRequest(nc, subject, reply, data, (int)len);
    conn_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

void *avant_nats_request(int64_t id, const char *subject, const char *data, int64_t len, int64_t timeout_ms) {
    if (id <= 0 || !nats_token_ok(subject, 0) || len < 0 || len > 2147483647LL || timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsConn *h = NULL;
    natsConnection *nc = conn_acquire_by_id(id, &h);
    if (!nc) {
        set_closed_err();
        return NULL;
    }
    natsMsg *reply = NULL;
    natsStatus s = natsConnection_Request(&reply, nc, subject, data, (int)len, clamp_timeout_ms(timeout_ms));
    conn_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
    }
    return reply;
}

void *avant_nats_subscribe(int64_t id, const char *subject) {
    if (id <= 0 || !nats_token_ok(subject, 1)) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsConn *h = NULL;
    natsConnection *nc = conn_acquire_by_id(id, &h);
    if (!nc) {
        set_closed_err();
        return NULL;
    }
    natsSubscription *sub = NULL;
    natsStatus s = natsConnection_SubscribeSync(&sub, nc, subject);
    if (s != NATS_OK) {
        conn_release(h);
        set_err(s);
        return NULL;
    }
    AvantNatsSub *sh = (AvantNatsSub *)calloc(1, sizeof(AvantNatsSub));
    if (!sh) {
        natsSubscription_Destroy(sub);
        conn_release(h);
        set_err(NATS_NO_MEMORY);
        return NULL;
    }
    pthread_mutex_init(&sh->mu, NULL);
    sh->sub = sub;
    sh->conn = h; /* transfers our conn_acquire_by_id ref to sh */
    sh->refcount = 1;
    sh->closed = 0;
    return sh;
}

void *avant_nats_queue_subscribe(int64_t id, const char *subject, const char *queue) {
    if (id <= 0 || !nats_token_ok(subject, 1) || !nats_token_ok(queue, 0)) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsConn *h = NULL;
    natsConnection *nc = conn_acquire_by_id(id, &h);
    if (!nc) {
        set_closed_err();
        return NULL;
    }
    natsSubscription *sub = NULL;
    natsStatus s = natsConnection_QueueSubscribeSync(&sub, nc, subject, queue);
    if (s != NATS_OK) {
        conn_release(h);
        set_err(s);
        return NULL;
    }
    AvantNatsSub *sh = (AvantNatsSub *)calloc(1, sizeof(AvantNatsSub));
    if (!sh) {
        natsSubscription_Destroy(sub);
        conn_release(h);
        set_err(NATS_NO_MEMORY);
        return NULL;
    }
    pthread_mutex_init(&sh->mu, NULL);
    sh->sub = sub;
    sh->conn = h; /* transfers our conn_acquire_by_id ref to sh */
    sh->refcount = 1;
    sh->closed = 0;
    return sh;
}

static char g_nowait_timeout_sentinel;

int32_t avant_nats_is_timeout_sentinel(const void *p) {
    return p == (const void *)&g_nowait_timeout_sentinel ? 1 : 0;
}

void *avant_nats_next_msg_nowait_status(void *handle) {
    if (!handle) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsSub *sh = (AvantNatsSub *)handle;
    natsSubscription *sub = sub_acquire(sh);
    if (!sub) {
        set_err(NATS_INVALID_SUBSCRIPTION);
        return NULL;
    }
    natsMsg *msg = NULL;
    natsStatus s = natsSubscription_NextMsg(&msg, sub, 0);
    sub_release(sh);
    if (s == NATS_OK) {
        return msg;
    }
    if (s == NATS_TIMEOUT) {
        return (void *)&g_nowait_timeout_sentinel;
    }
    set_err(s);
    return NULL;
}

void *avant_nats_next_msg(void *handle, int64_t timeout_ms) {
    if (!handle || timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsSub *sh = (AvantNatsSub *)handle;
    natsSubscription *sub = sub_acquire(sh);
    if (!sub) {
        set_err(NATS_INVALID_SUBSCRIPTION);
        return NULL;
    }
    natsMsg *msg = NULL;
    natsStatus s = natsSubscription_NextMsg(&msg, sub, clamp_timeout_ms(timeout_ms));
    sub_release(sh);
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
    }
    return msg;
}

int32_t avant_nats_unsubscribe(void *handle) {
    if (!handle) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsSub *sh = (AvantNatsSub *)handle;
    natsSubscription *sub = sub_acquire(sh);
    if (!sub) {
        set_err(NATS_INVALID_SUBSCRIPTION);
        return (int32_t)NATS_INVALID_SUBSCRIPTION;
    }
    natsStatus s = natsSubscription_Unsubscribe(sub);
    sub_release(sh);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

void avant_nats_sub_destroy(void *handle) {
    AvantNatsSub *sh = (AvantNatsSub *)handle;
    if (!sh) return;
    pthread_mutex_lock(&sh->mu);
    if (sh->closed) {
        pthread_mutex_unlock(&sh->mu);
        return;
    }
    sh->closed = 1;
    natsSubscription *sub = sh->sub;
    pthread_mutex_unlock(&sh->mu);
    if (sub && natsSubscription_IsValid(sub)) {
        natsSubscription_Unsubscribe(sub);
    }
    sub_release(sh);
}

int32_t avant_nats_flush(int64_t id, int64_t timeout_ms) {
    if (id <= 0 || timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsConn *h = NULL;
    natsConnection *nc = conn_acquire_by_id(id, &h);
    if (!nc) {
        set_closed_err();
        return (int32_t)NATS_CONNECTION_CLOSED;
    }
    natsStatus s = (timeout_ms > 0)
        ? natsConnection_FlushTimeout(nc, clamp_timeout_ms(timeout_ms))
        : natsConnection_Flush(nc);
    conn_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

const char *avant_nats_msg_subject(void *m) {
    const char *s = m ? natsMsg_GetSubject((const natsMsg *)m) : NULL;
    return s ? s : "";
}

const char *avant_nats_msg_reply(void *m) {
    const char *s = m ? natsMsg_GetReply((const natsMsg *)m) : NULL;
    return (s && s[0]) ? s : NULL;
}

const uint8_t *avant_nats_msg_data(void *m) {
    return m ? (const uint8_t *)natsMsg_GetData((const natsMsg *)m) : (const uint8_t *)"";
}

int64_t avant_nats_msg_len(void *m) {
    return m ? (int64_t)natsMsg_GetDataLength((const natsMsg *)m) : 0;
}

void avant_nats_msg_destroy(void *m) {
    if (m) natsMsg_Destroy((natsMsg *)m);
}

/* ---- Zero-copy Bytes payload entrypoints ---- */

int32_t avant_nats_publish_bytes(int64_t id, const char *subject, const uint8_t *data, int64_t len) {
    return avant_nats_publish(id, subject, (const char *)data, len);
}

int32_t avant_nats_publish_request_bytes(int64_t id, const char *subject, const char *reply, const uint8_t *data, int64_t len) {
    return avant_nats_publish_request(id, subject, reply, (const char *)data, len);
}

void *avant_nats_request_bytes(int64_t id, const char *subject, const uint8_t *data, int64_t len, int64_t timeout_ms) {
    return avant_nats_request(id, subject, (const char *)data, len, timeout_ms);
}

/* ---- JetStream Context (thread-safe const class JetStream handle) ---- */

typedef struct {
    jsCtx *js;
    AvantNatsConn *conn;
    _Atomic int refcount;
    _Atomic int closed;
} AvantNatsJs;

typedef struct {
    int64_t id;
    AvantNatsJs *js;
} JsSlot;

static pthread_rwlock_t g_js_rw = PTHREAD_RWLOCK_INITIALIZER;
static JsSlot *g_js = NULL;
static size_t g_js_cap = 0;
static int64_t g_next_js_id = 1;

static void js_release(AvantNatsJs *h) {
    if (!h) return;
    if (atomic_fetch_sub_explicit(&h->refcount, 1, memory_order_acq_rel) == 1) {
        jsCtx *js = h->js;
        AvantNatsConn *conn = h->conn;
        h->js = NULL;
        h->conn = NULL;
        if (js) jsCtx_Destroy(js);
        if (conn) conn_release(conn);
        free(h);
    }
}

static int64_t js_table_insert(AvantNatsJs *h) {
    pthread_rwlock_wrlock(&g_js_rw);
    size_t slot = g_js_cap;
    for (size_t i = 0; i < g_js_cap; i++) {
        if (g_js[i].id == 0) {
            slot = i;
            break;
        }
    }
    if (slot == g_js_cap) {
        size_t new_cap = g_js_cap ? g_js_cap * 2 : 16;
        JsSlot *grown = (JsSlot *)realloc(g_js, new_cap * sizeof(JsSlot));
        if (!grown) {
            pthread_rwlock_unlock(&g_js_rw);
            return 0;
        }
        memset(grown + g_js_cap, 0, (new_cap - g_js_cap) * sizeof(JsSlot));
        g_js = grown;
        slot = g_js_cap;
        g_js_cap = new_cap;
    }
    int64_t id = 0;
    for (;;) {
        id = g_next_js_id;
        g_next_js_id = (g_next_js_id == INT64_MAX) ? 1 : (g_next_js_id + 1);
        int in_use = 0;
        for (size_t i = 0; i < g_js_cap; i++) {
            if (g_js[i].id == id) {
                in_use = 1;
                break;
            }
        }
        if (!in_use) break;
    }
    g_js[slot].id = id;
    g_js[slot].js = h;
    pthread_rwlock_unlock(&g_js_rw);
    return id;
}

static jsCtx *js_acquire_by_id(int64_t id, AvantNatsJs **out_h) {
    *out_h = NULL;
    if (id <= 0) return NULL;
    pthread_rwlock_rdlock(&g_js_rw);
    AvantNatsJs *h = NULL;
    for (size_t i = 0; i < g_js_cap; i++) {
        if (g_js[i].id == id) {
            h = g_js[i].js;
            break;
        }
    }
    if (!h || atomic_load_explicit(&h->closed, memory_order_acquire) || !h->js) {
        pthread_rwlock_unlock(&g_js_rw);
        return NULL;
    }
    atomic_fetch_add_explicit(&h->refcount, 1, memory_order_relaxed);
    jsCtx *js = h->js;
    pthread_rwlock_unlock(&g_js_rw);
    *out_h = h;
    return js;
}

static AvantNatsJs *js_table_remove(int64_t id) {
    if (id <= 0) return NULL;
    pthread_rwlock_wrlock(&g_js_rw);
    AvantNatsJs *h = NULL;
    for (size_t i = 0; i < g_js_cap; i++) {
        if (g_js[i].id == id) {
            h = g_js[i].js;
            g_js[i].id = 0;
            g_js[i].js = NULL;
            break;
        }
    }
    pthread_rwlock_unlock(&g_js_rw);
    return h;
}

int64_t avant_nats_js_new(int64_t conn_id, int64_t timeout_ms) {
    if (conn_id <= 0 || timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return 0;
    }
    AvantNatsConn *conn_h = NULL;
    natsConnection *nc = conn_acquire_by_id(conn_id, &conn_h);
    if (!nc) {
        set_closed_err();
        return 0;
    }
    jsOptions opts;
    jsOptions_Init(&opts);
    if (timeout_ms > 0) opts.Wait = clamp_timeout_ms(timeout_ms);
    jsCtx *js = NULL;
    natsStatus s = natsConnection_JetStream(&js, nc, &opts);
    if (s != NATS_OK) {
        conn_release(conn_h);
        set_err(s);
        return 0;
    }
    AvantNatsJs *h = (AvantNatsJs *)calloc(1, sizeof(AvantNatsJs));
    if (!h) {
        jsCtx_Destroy(js);
        conn_release(conn_h);
        set_err(NATS_NO_MEMORY);
        return 0;
    }
    h->js = js;
    h->conn = conn_h; /* transfer conn ref */
    atomic_init(&h->refcount, 1);
    atomic_init(&h->closed, 0);
    int64_t id = js_table_insert(h);
    if (id <= 0) {
        jsCtx_Destroy(js);
        conn_release(conn_h);
        free(h);
        set_err(NATS_NO_MEMORY);
        return 0;
    }
    g_last_err[0] = '\0';
    g_last_is_timeout = 0;
    return id;
}

void avant_nats_js_close(int64_t id) {
    AvantNatsJs *h = js_table_remove(id);
    if (!h) return;
    if (atomic_exchange_explicit(&h->closed, 1, memory_order_acq_rel)) {
        js_release(h);
        return;
    }
    js_release(h);
}

void *avant_nats_js_add_stream(int64_t js_id, const char *name, const char *subjects_nl, int64_t max_msgs, int64_t max_bytes, int32_t storage_memory) {
    if (js_id <= 0 || !nats_token_ok(name, 0) || !subjects_nl || !subjects_nl[0] ||
        max_msgs < -1 || max_bytes < -1) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsJs *h = NULL;
    jsCtx *js = js_acquire_by_id(js_id, &h);
    if (!js) {
        set_closed_err();
        return NULL;
    }
    size_t slen = strlen(subjects_nl);
    char *copy = (char *)malloc(slen + 1);
    if (!copy) {
        js_release(h);
        set_err(NATS_NO_MEMORY);
        return NULL;
    }
    memcpy(copy, subjects_nl, slen + 1);

    size_t count = 1;
    for (char *p = copy; *p; p++) {
        if (*p == '\n') count++;
    }
    if (count > 2147483647u) {
        free(copy);
        js_release(h);
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    const char **subjs = (const char **)calloc(count, sizeof(const char *));
    if (!subjs) {
        free(copy);
        js_release(h);
        set_err(NATS_NO_MEMORY);
        return NULL;
    }
    size_t n = 0;
    char *cur = copy;
    for (;;) {
        char *nl = strchr(cur, '\n');
        if (nl) *nl = '\0';
        if (!*cur || !nats_token_ok(cur, 1)) {
            free(subjs);
            free(copy);
            js_release(h);
            set_err(NATS_INVALID_ARG);
            return NULL;
        }
        subjs[n++] = cur;
        if (!nl) break;
        cur = nl + 1;
    }

    jsStreamConfig cfg;
    jsStreamConfig_Init(&cfg);
    cfg.Name = name;
    cfg.Subjects = subjs;
    cfg.SubjectsLen = (int)n;
    if (max_msgs >= 0) cfg.MaxMsgs = max_msgs;
    if (max_bytes >= 0) cfg.MaxBytes = max_bytes;
    cfg.Storage = storage_memory ? js_MemoryStorage : js_FileStorage;

    jsStreamInfo *si = NULL;
    jsErrCode jerr = 0;
    natsStatus s = js_AddStream(&si, js, &cfg, NULL, &jerr);
    free(subjs);
    free(copy);
    js_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
    }
    return si;
}

void *avant_nats_js_stream_info(int64_t js_id, const char *name) {
    if (js_id <= 0 || !nats_token_ok(name, 0)) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsJs *h = NULL;
    jsCtx *js = js_acquire_by_id(js_id, &h);
    if (!js) {
        set_closed_err();
        return NULL;
    }
    jsStreamInfo *si = NULL;
    jsErrCode jerr = 0;
    natsStatus s = js_GetStreamInfo(&si, js, name, NULL, &jerr);
    js_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
    }
    return si;
}

int32_t avant_nats_js_delete_stream(int64_t js_id, const char *name) {
    if (js_id <= 0 || !nats_token_ok(name, 0)) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsJs *h = NULL;
    jsCtx *js = js_acquire_by_id(js_id, &h);
    if (!js) {
        set_closed_err();
        return (int32_t)NATS_CONNECTION_CLOSED;
    }
    jsErrCode jerr = 0;
    natsStatus s = js_DeleteStream(js, name, NULL, &jerr);
    js_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

int32_t avant_nats_js_purge_stream(int64_t js_id, const char *name) {
    if (js_id <= 0 || !nats_token_ok(name, 0)) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsJs *h = NULL;
    jsCtx *js = js_acquire_by_id(js_id, &h);
    if (!js) {
        set_closed_err();
        return (int32_t)NATS_CONNECTION_CLOSED;
    }
    jsErrCode jerr = 0;
    natsStatus s = js_PurgeStream(js, name, NULL, &jerr);
    js_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

const char *avant_nats_js_si_name(void *p) {
    jsStreamInfo *si = (jsStreamInfo *)p;
    return (si && si->Config && si->Config->Name) ? si->Config->Name : "";
}
int64_t avant_nats_js_si_msgs(void *p) {
    jsStreamInfo *si = (jsStreamInfo *)p;
    return si ? (int64_t)si->State.Msgs : 0;
}
int64_t avant_nats_js_si_bytes(void *p) {
    jsStreamInfo *si = (jsStreamInfo *)p;
    return si ? (int64_t)si->State.Bytes : 0;
}
int64_t avant_nats_js_si_first_seq(void *p) {
    jsStreamInfo *si = (jsStreamInfo *)p;
    return si ? (int64_t)si->State.FirstSeq : 0;
}
int64_t avant_nats_js_si_last_seq(void *p) {
    jsStreamInfo *si = (jsStreamInfo *)p;
    return si ? (int64_t)si->State.LastSeq : 0;
}
int64_t avant_nats_js_si_consumers(void *p) {
    jsStreamInfo *si = (jsStreamInfo *)p;
    return si ? si->State.Consumers : 0;
}
void avant_nats_js_si_destroy(void *p) {
    if (p) jsStreamInfo_Destroy((jsStreamInfo *)p);
}

void *avant_nats_js_publish(int64_t js_id, const char *subject, const void *data, int64_t len) {
    if (js_id <= 0 || !nats_token_ok(subject, 0) || len < 0 || len > 2147483647LL) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsJs *h = NULL;
    jsCtx *js = js_acquire_by_id(js_id, &h);
    if (!js) {
        set_closed_err();
        return NULL;
    }
    jsPubAck *pa = NULL;
    jsErrCode jerr = 0;
    natsStatus s = js_Publish(&pa, js, subject, data, (int)len, NULL, &jerr);
    js_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
    }
    return pa;
}

void *avant_nats_js_publish_bytes(int64_t js_id, const char *subject, const uint8_t *data, int64_t len) {
    return avant_nats_js_publish(js_id, subject, data, len);
}

const char *avant_nats_js_pa_stream(void *p) {
    jsPubAck *pa = (jsPubAck *)p;
    return (pa && pa->Stream) ? pa->Stream : "";
}
int64_t avant_nats_js_pa_seq(void *p) {
    jsPubAck *pa = (jsPubAck *)p;
    return pa ? (int64_t)pa->Sequence : 0;
}
int32_t avant_nats_js_pa_duplicate(void *p) {
    jsPubAck *pa = (jsPubAck *)p;
    return (pa && pa->Duplicate) ? 1 : 0;
}
void avant_nats_js_pa_destroy(void *p) {
    if (p) jsPubAck_Destroy((jsPubAck *)p);
}

static AvantNatsSub *wrap_js_sub(natsSubscription *sub, AvantNatsConn *conn_h) {
    AvantNatsSub *sh = (AvantNatsSub *)calloc(1, sizeof(AvantNatsSub));
    if (!sh) {
        natsSubscription_Destroy(sub);
        return NULL;
    }
    pthread_mutex_init(&sh->mu, NULL);
    sh->sub = sub;
    atomic_fetch_add_explicit(&conn_h->refcount, 1, memory_order_relaxed);
    sh->conn = conn_h;
    sh->refcount = 1;
    sh->closed = 0;
    return sh;
}

void *avant_nats_js_subscribe_sync(int64_t js_id, const char *subject, const char *durable) {
    if (js_id <= 0 || !nats_token_ok(subject, 1)) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    if (durable && durable[0] && !nats_token_ok(durable, 0)) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsJs *h = NULL;
    jsCtx *js = js_acquire_by_id(js_id, &h);
    if (!js) {
        set_closed_err();
        return NULL;
    }
    jsSubOptions sopts;
    jsSubOptions_Init(&sopts);
    if (durable && durable[0]) {
        sopts.Config.Durable = durable;
    }
    natsSubscription *sub = NULL;
    jsErrCode jerr = 0;
    natsStatus s = js_SubscribeSync(&sub, js, subject, NULL, &sopts, &jerr);
    if (s != NATS_OK) {
        js_release(h);
        set_err(s);
        return NULL;
    }
    AvantNatsSub *sh = wrap_js_sub(sub, h->conn);
    js_release(h);
    if (!sh) {
        set_err(NATS_NO_MEMORY);
        return NULL;
    }
    return sh;
}

void *avant_nats_js_pull_subscribe(int64_t js_id, const char *subject, const char *durable) {
    if (js_id <= 0 || !nats_token_ok(subject, 1) || !nats_token_ok(durable, 0)) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsJs *h = NULL;
    jsCtx *js = js_acquire_by_id(js_id, &h);
    if (!js) {
        set_closed_err();
        return NULL;
    }
    natsSubscription *sub = NULL;
    jsErrCode jerr = 0;
    natsStatus s = js_PullSubscribe(&sub, js, subject, durable, NULL, NULL, &jerr);
    if (s != NATS_OK) {
        js_release(h);
        set_err(s);
        return NULL;
    }
    AvantNatsSub *sh = wrap_js_sub(sub, h->conn);
    js_release(h);
    if (!sh) {
        set_err(NATS_NO_MEMORY);
        return NULL;
    }
    return sh;
}

typedef struct {
    natsMsg *msg;
    AvantNatsSub *sub;
} AvantNatsJsMsg;

static void sub_retain(AvantNatsSub *sh) {
    if (!sh) return;
    pthread_mutex_lock(&sh->mu);
    sh->refcount += 1;
    pthread_mutex_unlock(&sh->mu);
}

static AvantNatsJsMsg *wrap_js_msg_c(natsMsg *msg, AvantNatsSub *sh) {
    AvantNatsJsMsg *jm = (AvantNatsJsMsg *)calloc(1, sizeof(AvantNatsJsMsg));
    if (!jm) {
        natsMsg_Destroy(msg);
        set_err(NATS_NO_MEMORY);
        return NULL;
    }
    sub_retain(sh);
    jm->msg = msg;
    jm->sub = sh;
    return jm;
}

void *avant_nats_js_msg_raw(void *p) {
    return p ? ((AvantNatsJsMsg *)p)->msg : NULL;
}

void avant_nats_js_msg_destroy(void *p) {
    if (!p) return;
    AvantNatsJsMsg *jm = (AvantNatsJsMsg *)p;
    if (jm->msg) natsMsg_Destroy(jm->msg);
    if (jm->sub) sub_release(jm->sub);
    free(jm);
}

void *avant_nats_js_next_msg(void *handle, int64_t timeout_ms) {
    if (!handle || timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsSub *sh = (AvantNatsSub *)handle;
    natsSubscription *sub = sub_acquire(sh);
    if (!sub) {
        set_err(NATS_INVALID_SUBSCRIPTION);
        return NULL;
    }
    natsMsg *msg = NULL;
    natsStatus s = natsSubscription_NextMsg(&msg, sub, clamp_timeout_ms(timeout_ms));
    if (s != NATS_OK) {
        sub_release(sh);
        set_err(s);
        return NULL;
    }
    AvantNatsJsMsg *jm = wrap_js_msg_c(msg, sh);
    sub_release(sh);
    return jm;
}

typedef struct {
    natsMsgList list;
    AvantNatsSub *sub;
} AvantNatsMsgBatch;

void *avant_nats_js_fetch(void *handle, int32_t batch, int64_t timeout_ms) {
    if (!handle || batch <= 0 || timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsSub *sh = (AvantNatsSub *)handle;
    natsSubscription *sub = sub_acquire(sh);
    if (!sub) {
        set_err(NATS_INVALID_SUBSCRIPTION);
        return NULL;
    }
    AvantNatsMsgBatch *b = (AvantNatsMsgBatch *)calloc(1, sizeof(AvantNatsMsgBatch));
    if (!b) {
        sub_release(sh);
        set_err(NATS_NO_MEMORY);
        return NULL;
    }
    jsErrCode jerr = 0;
    natsStatus s = natsSubscription_Fetch(&b->list, sub, (int)batch, clamp_timeout_ms(timeout_ms), &jerr);
    if (s != NATS_OK) {
        natsMsgList_Destroy(&b->list);
        free(b);
        sub_release(sh);
        set_err(s);
        return NULL;
    }
    b->sub = sh; /* transfer sub_acquire ref to batch */
    return b;
}

int32_t avant_nats_js_batch_len(void *bp) {
    if (!bp) return 0;
    return (int32_t)((AvantNatsMsgBatch *)bp)->list.Count;
}

void *avant_nats_js_batch_take(void *bp, int64_t idx) {
    if (!bp) return NULL;
    AvantNatsMsgBatch *b = (AvantNatsMsgBatch *)bp;
    if (idx < 0 || idx >= b->list.Count) return NULL;
    natsMsg *m = b->list.Msgs[idx];
    if (!m) return NULL;
    b->list.Msgs[idx] = NULL;
    return wrap_js_msg_c(m, b->sub);
}

void avant_nats_js_batch_destroy(void *bp) {
    if (!bp) return;
    AvantNatsMsgBatch *b = (AvantNatsMsgBatch *)bp;
    natsMsgList_Destroy(&b->list);
    if (b->sub) sub_release(b->sub);
    free(b);
}

int32_t avant_nats_msg_ack(void *p) {
    if (!p || !((AvantNatsJsMsg *)p)->msg) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    natsStatus s = natsMsg_Ack(((AvantNatsJsMsg *)p)->msg, NULL);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

int32_t avant_nats_msg_ack_sync(void *p) {
    if (!p || !((AvantNatsJsMsg *)p)->msg) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    jsErrCode jerr = 0;
    natsStatus s = natsMsg_AckSync(((AvantNatsJsMsg *)p)->msg, NULL, &jerr);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

int32_t avant_nats_msg_nak(void *p) {
    if (!p || !((AvantNatsJsMsg *)p)->msg) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    natsStatus s = natsMsg_Nak(((AvantNatsJsMsg *)p)->msg, NULL);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

/* ---- JetStream Key-Value Store (thread-safe const class KvStore handle) ---- */

typedef struct {
    kvStore *kv;
    AvantNatsJs *js;
    _Atomic int refcount;
    _Atomic int closed;
} AvantNatsKv;

typedef struct {
    int64_t id;
    AvantNatsKv *kv;
} KvSlot;

static pthread_rwlock_t g_kv_rw = PTHREAD_RWLOCK_INITIALIZER;
static KvSlot *g_kv = NULL;
static size_t g_kv_cap = 0;
static int64_t g_next_kv_id = 1;

static void kv_release(AvantNatsKv *h) {
    if (!h) return;
    if (atomic_fetch_sub_explicit(&h->refcount, 1, memory_order_acq_rel) == 1) {
        kvStore *kv = h->kv;
        AvantNatsJs *js = h->js;
        h->kv = NULL;
        h->js = NULL;
        if (kv) kvStore_Destroy(kv);
        if (js) js_release(js);
        free(h);
    }
}

static int64_t kv_table_insert(AvantNatsKv *h) {
    pthread_rwlock_wrlock(&g_kv_rw);
    size_t slot = g_kv_cap;
    for (size_t i = 0; i < g_kv_cap; i++) {
        if (g_kv[i].id == 0) {
            slot = i;
            break;
        }
    }
    if (slot == g_kv_cap) {
        size_t new_cap = g_kv_cap ? g_kv_cap * 2 : 16;
        KvSlot *grown = (KvSlot *)realloc(g_kv, new_cap * sizeof(KvSlot));
        if (!grown) {
            pthread_rwlock_unlock(&g_kv_rw);
            return 0;
        }
        memset(grown + g_kv_cap, 0, (new_cap - g_kv_cap) * sizeof(KvSlot));
        g_kv = grown;
        slot = g_kv_cap;
        g_kv_cap = new_cap;
    }
    int64_t id = 0;
    for (;;) {
        id = g_next_kv_id;
        g_next_kv_id = (g_next_kv_id == INT64_MAX) ? 1 : (g_next_kv_id + 1);
        int in_use = 0;
        for (size_t i = 0; i < g_kv_cap; i++) {
            if (g_kv[i].id == id) {
                in_use = 1;
                break;
            }
        }
        if (!in_use) break;
    }
    g_kv[slot].id = id;
    g_kv[slot].kv = h;
    pthread_rwlock_unlock(&g_kv_rw);
    return id;
}

static kvStore *kv_acquire_by_id(int64_t id, AvantNatsKv **out_h) {
    *out_h = NULL;
    if (id <= 0) return NULL;
    pthread_rwlock_rdlock(&g_kv_rw);
    AvantNatsKv *h = NULL;
    for (size_t i = 0; i < g_kv_cap; i++) {
        if (g_kv[i].id == id) {
            h = g_kv[i].kv;
            break;
        }
    }
    if (!h || atomic_load_explicit(&h->closed, memory_order_acquire) || !h->kv) {
        pthread_rwlock_unlock(&g_kv_rw);
        return NULL;
    }
    atomic_fetch_add_explicit(&h->refcount, 1, memory_order_relaxed);
    kvStore *kv = h->kv;
    pthread_rwlock_unlock(&g_kv_rw);
    *out_h = h;
    return kv;
}

static AvantNatsKv *kv_table_remove(int64_t id) {
    if (id <= 0) return NULL;
    pthread_rwlock_wrlock(&g_kv_rw);
    AvantNatsKv *h = NULL;
    for (size_t i = 0; i < g_kv_cap; i++) {
        if (g_kv[i].id == id) {
            h = g_kv[i].kv;
            g_kv[i].id = 0;
            g_kv[i].kv = NULL;
            break;
        }
    }
    pthread_rwlock_unlock(&g_kv_rw);
    return h;
}

static int64_t kv_wrap(kvStore *kv, AvantNatsJs *js_h) {
    AvantNatsKv *h = (AvantNatsKv *)calloc(1, sizeof(AvantNatsKv));
    if (!h) {
        kvStore_Destroy(kv);
        js_release(js_h);
        set_err(NATS_NO_MEMORY);
        return 0;
    }
    h->kv = kv;
    h->js = js_h; /* transfers js_h ref */
    atomic_init(&h->refcount, 1);
    atomic_init(&h->closed, 0);
    int64_t id = kv_table_insert(h);
    if (id <= 0) {
        kvStore_Destroy(kv);
        js_release(js_h);
        free(h);
        set_err(NATS_NO_MEMORY);
        return 0;
    }
    return id;
}

int64_t avant_nats_kv_create(int64_t js_id, const char *bucket, int32_t history, int64_t max_bytes) {
    if (js_id <= 0 || !nats_token_ok(bucket, 0) || history < 1 || history > 64 || max_bytes < -1) {
        set_err(NATS_INVALID_ARG);
        return 0;
    }
    AvantNatsJs *js_h = NULL;
    jsCtx *js = js_acquire_by_id(js_id, &js_h);
    if (!js) {
        set_closed_err();
        return 0;
    }
    kvConfig cfg;
    kvConfig_Init(&cfg);
    cfg.Bucket = bucket;
    cfg.History = (uint8_t)history;
    if (max_bytes >= 0) cfg.MaxBytes = max_bytes;
    kvStore *kv = NULL;
    natsStatus s = js_CreateKeyValue(&kv, js, &cfg);
    if (s != NATS_OK) {
        js_release(js_h);
        set_err(s);
        return 0;
    }
    return kv_wrap(kv, js_h);
}

int64_t avant_nats_kv_open(int64_t js_id, const char *bucket) {
    if (js_id <= 0 || !nats_token_ok(bucket, 0)) {
        set_err(NATS_INVALID_ARG);
        return 0;
    }
    AvantNatsJs *js_h = NULL;
    jsCtx *js = js_acquire_by_id(js_id, &js_h);
    if (!js) {
        set_closed_err();
        return 0;
    }
    kvStore *kv = NULL;
    natsStatus s = js_KeyValue(&kv, js, bucket);
    if (s != NATS_OK) {
        js_release(js_h);
        set_err(s);
        return 0;
    }
    return kv_wrap(kv, js_h);
}

int32_t avant_nats_kv_delete_bucket(int64_t js_id, const char *bucket) {
    if (js_id <= 0 || !nats_token_ok(bucket, 0)) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsJs *js_h = NULL;
    jsCtx *js = js_acquire_by_id(js_id, &js_h);
    if (!js) {
        set_closed_err();
        return (int32_t)NATS_CONNECTION_CLOSED;
    }
    natsStatus s = js_DeleteKeyValue(js, bucket);
    js_release(js_h);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

void avant_nats_kv_close(int64_t id) {
    AvantNatsKv *h = kv_table_remove(id);
    if (!h) return;
    if (atomic_exchange_explicit(&h->closed, 1, memory_order_acq_rel)) {
        kv_release(h);
        return;
    }
    kv_release(h);
}

int64_t avant_nats_kv_put(int64_t kv_id, const char *key, const void *data, int64_t len) {
    if (kv_id <= 0 || !nats_token_ok(key, 0) || len < 0 || len > 2147483647LL) {
        set_err(NATS_INVALID_ARG);
        return -1;
    }
    AvantNatsKv *h = NULL;
    kvStore *kv = kv_acquire_by_id(kv_id, &h);
    if (!kv) {
        set_closed_err();
        return -1;
    }
    uint64_t rev = 0;
    natsStatus s = kvStore_Put(&rev, kv, key, data, (int)len);
    kv_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return -1;
    }
    return (int64_t)rev;
}

int64_t avant_nats_kv_put_bytes(int64_t kv_id, const char *key, const uint8_t *data, int64_t len) {
    return avant_nats_kv_put(kv_id, key, data, len);
}

static char g_kv_not_found_sentinel;

int32_t avant_nats_kv_is_not_found(const void *p) {
    return p == (const void *)&g_kv_not_found_sentinel ? 1 : 0;
}

void *avant_nats_kv_get(int64_t kv_id, const char *key) {
    if (kv_id <= 0 || !nats_token_ok(key, 0)) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsKv *h = NULL;
    kvStore *kv = kv_acquire_by_id(kv_id, &h);
    if (!kv) {
        set_closed_err();
        return NULL;
    }
    kvEntry *e = NULL;
    natsStatus s = kvStore_Get(&e, kv, key);
    kv_release(h);
    if (s == NATS_NOT_FOUND) {
        return (void *)&g_kv_not_found_sentinel;
    }
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
    }
    if (kvEntry_Operation(e) != kvOp_Put) {
        kvEntry_Destroy(e);
        return (void *)&g_kv_not_found_sentinel;
    }
    return e;
}

int32_t avant_nats_kv_delete(int64_t kv_id, const char *key) {
    if (kv_id <= 0 || !nats_token_ok(key, 0)) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsKv *h = NULL;
    kvStore *kv = kv_acquire_by_id(kv_id, &h);
    if (!kv) {
        set_closed_err();
        return (int32_t)NATS_CONNECTION_CLOSED;
    }
    natsStatus s = kvStore_Delete(kv, key);
    kv_release(h);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

const char *avant_nats_kv_entry_bucket(void *e) {
    const char *s = e ? kvEntry_Bucket((const kvEntry *)e) : NULL;
    return s ? s : "";
}
const char *avant_nats_kv_entry_key(void *e) {
    const char *s = e ? kvEntry_Key((const kvEntry *)e) : NULL;
    return s ? s : "";
}
const uint8_t *avant_nats_kv_entry_val(void *e) {
    return e ? (const uint8_t *)kvEntry_Value((const kvEntry *)e) : (const uint8_t *)"";
}
int64_t avant_nats_kv_entry_len(void *e) {
    return e ? (int64_t)kvEntry_ValueLen((const kvEntry *)e) : 0;
}
int64_t avant_nats_kv_entry_rev(void *e) {
    return e ? (int64_t)kvEntry_Revision((const kvEntry *)e) : 0;
}
int64_t avant_nats_kv_entry_created(void *e) {
    return e ? kvEntry_Created((const kvEntry *)e) : 0;
}
void avant_nats_kv_entry_destroy(void *e) {
    if (e) kvEntry_Destroy((kvEntry *)e);
}
