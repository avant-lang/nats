#include <nats/nats.h>
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

static _Thread_local char g_last_err[256];

static void set_err_str(const char *src) {
    if (!src || !src[0]) src = "unknown nats error";
    size_t n = strlen(src);
    if (n >= sizeof(g_last_err)) n = sizeof(g_last_err) - 1;
    memcpy(g_last_err, src, n);
    g_last_err[n] = '\0';
}

static void set_err(natsStatus s) {
    set_err_str(natsStatus_GetText(s));
}

const char *avant_nats_last_err(void) {
    return g_last_err;
}

static int64_t clamp_timeout_ms(int64_t ms) {
    return ms > 3153600000000LL ? 3153600000000LL : ms;
}

typedef struct {
    pthread_mutex_t mu;
    natsConnection *nc;
    int refcount;
    int closed;
} AvantNatsConn;

typedef struct {
    pthread_mutex_t mu;
    natsSubscription *sub;
    AvantNatsConn *conn;
    int refcount;
    int closed;
} AvantNatsSub;

static natsConnection *conn_acquire(AvantNatsConn *h) {
    if (!h) return NULL;
    pthread_mutex_lock(&h->mu);
    if (h->closed || !h->nc) {
        pthread_mutex_unlock(&h->mu);
        return NULL;
    }
    h->refcount += 1;
    natsConnection *nc = h->nc;
    pthread_mutex_unlock(&h->mu);
    return nc;
}

static void conn_release(AvantNatsConn *h) {
    if (!h) return;
    pthread_mutex_lock(&h->mu);
    h->refcount -= 1;
    int destroy = (h->refcount == 0);
    natsConnection *nc = destroy ? h->nc : NULL;
    if (destroy) h->nc = NULL;
    pthread_mutex_unlock(&h->mu);
    if (destroy) {
        if (nc) natsConnection_Destroy(nc);
        pthread_mutex_destroy(&h->mu);
        free(h);
    }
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

void *avant_nats_connect(const char *url, int64_t timeout_ms) {
    if (timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    natsOptions *opts = NULL;
    natsStatus s = natsOptions_Create(&opts);
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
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
        return NULL;
    }
    AvantNatsConn *h = (AvantNatsConn *)calloc(1, sizeof(AvantNatsConn));
    if (!h) {
        natsConnection_Close(nc);
        natsConnection_Destroy(nc);
        set_err(NATS_NO_MEMORY);
        return NULL;
    }
    pthread_mutex_init(&h->mu, NULL);
    h->nc = nc;
    h->refcount = 1;
    h->closed = 0;
    g_last_err[0] = '\0';
    return h;
}

void avant_nats_close(void *handle) {
    AvantNatsConn *h = (AvantNatsConn *)handle;
    if (!h) return;
    pthread_mutex_lock(&h->mu);
    if (h->closed) {
        pthread_mutex_unlock(&h->mu);
        return;
    }
    h->closed = 1;
    natsConnection *nc = h->nc;
    pthread_mutex_unlock(&h->mu);
    if (nc) {
        natsConnection_Close(nc);
    }
    conn_release(h);
}

static int nats_token_ok(const char *s, int allow_wildcards) {
    if (!s || !s[0]) return 0;
    for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
        if (*p <= 0x20 || *p == 0x7f) return 0;
        if (!allow_wildcards && (*p == '*' || *p == '>')) return 0;
    }
    return 1;
}

int32_t avant_nats_publish(void *handle, const char *subject, const char *data, int64_t len) {
    if (!handle || !nats_token_ok(subject, 0) || len < 0 || len > 2147483647LL) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsConn *h = (AvantNatsConn *)handle;
    natsConnection *nc = conn_acquire(h);
    if (!nc) {
        set_err(NATS_CONNECTION_CLOSED);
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

int32_t avant_nats_publish_request(void *handle, const char *subject, const char *reply, const char *data, int64_t len) {
    if (!handle || !nats_token_ok(subject, 0) || (reply && reply[0] && !nats_token_ok(reply, 0)) || len < 0 || len > 2147483647LL) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsConn *h = (AvantNatsConn *)handle;
    natsConnection *nc = conn_acquire(h);
    if (!nc) {
        set_err(NATS_CONNECTION_CLOSED);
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

void *avant_nats_request(void *handle, const char *subject, const char *data, int64_t len, int64_t timeout_ms) {
    if (!handle || !nats_token_ok(subject, 0) || len < 0 || len > 2147483647LL || timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsConn *h = (AvantNatsConn *)handle;
    natsConnection *nc = conn_acquire(h);
    if (!nc) {
        set_err(NATS_CONNECTION_CLOSED);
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

void *avant_nats_subscribe(void *handle, const char *subject) {
    if (!handle || !nats_token_ok(subject, 1)) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsConn *h = (AvantNatsConn *)handle;
    natsConnection *nc = conn_acquire(h);
    if (!nc) {
        set_err(NATS_CONNECTION_CLOSED);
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
    sh->conn = h; /* transfers our conn_acquire ref to sh */
    sh->refcount = 1;
    sh->closed = 0;
    return sh;
}

void *avant_nats_queue_subscribe(void *handle, const char *subject, const char *queue) {
    if (!handle || !nats_token_ok(subject, 1) || !nats_token_ok(queue, 0)) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    AvantNatsConn *h = (AvantNatsConn *)handle;
    natsConnection *nc = conn_acquire(h);
    if (!nc) {
        set_err(NATS_CONNECTION_CLOSED);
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
    sh->conn = h; /* transfers our conn_acquire ref to sh */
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

void *avant_nats_next_msg_nowait(void *handle) {
    void *m = avant_nats_next_msg_nowait_status(handle);
    if (m == (void *)&g_nowait_timeout_sentinel) {
        return NULL;
    }
    return m;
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
    if (sub) {
        natsSubscription_Unsubscribe(sub);
    }
    sub_release(sh);
}

int32_t avant_nats_flush(void *handle, int64_t timeout_ms) {
    if (!handle || timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    AvantNatsConn *h = (AvantNatsConn *)handle;
    natsConnection *nc = conn_acquire(h);
    if (!nc) {
        set_err(NATS_CONNECTION_CLOSED);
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
