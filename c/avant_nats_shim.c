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
