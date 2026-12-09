#include <nats/nats.h>
#include <stdint.h>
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

void *avant_nats_connect(const char *url, int64_t timeout_ms) {
    natsOptions *opts = NULL;
    natsStatus s = natsOptions_Create(&opts);
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
    }
    s = natsOptions_SetURL(opts, url);
    if (s == NATS_OK && timeout_ms > 0) {
        s = natsOptions_SetTimeout(opts, timeout_ms);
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
    g_last_err[0] = '\0';
    return nc;
}

void avant_nats_close(void *nc) {
    if (nc) {
        natsConnection_Close((natsConnection *)nc);
        natsConnection_Destroy((natsConnection *)nc);
    }
}

static int nats_token_ok(const char *s, int allow_wildcards) {
    if (!s || !s[0]) return 0;
    for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
        if (*p <= 0x20 || *p == 0x7f) return 0;
        if (!allow_wildcards && (*p == '*' || *p == '>')) return 0;
    }
    return 1;
}

int32_t avant_nats_publish(void *nc, const char *subject, const char *data, int64_t len) {
    if (!nc || !nats_token_ok(subject, 0) || len < 0 || len > 2147483647LL) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    natsStatus s = natsConnection_Publish((natsConnection *)nc, subject, data, (int)len);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

int32_t avant_nats_publish_request(void *nc, const char *subject, const char *reply, const char *data, int64_t len) {
    if (!nc || !nats_token_ok(subject, 0) || (reply && reply[0] && !nats_token_ok(reply, 0)) || len < 0 || len > 2147483647LL) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    natsStatus s = natsConnection_PublishRequest((natsConnection *)nc, subject, reply, data, (int)len);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

void *avant_nats_request(void *nc, const char *subject, const char *data, int64_t len, int64_t timeout_ms) {
    if (!nc || !nats_token_ok(subject, 0) || len < 0 || len > 2147483647LL || timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    natsMsg *reply = NULL;
    natsStatus s = natsConnection_Request(&reply, (natsConnection *)nc, subject, data, (int)len, timeout_ms);
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
    }
    return reply;
}

void *avant_nats_subscribe(void *nc, const char *subject) {
    if (!nc || !nats_token_ok(subject, 1)) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    natsSubscription *sub = NULL;
    natsStatus s = natsConnection_SubscribeSync(&sub, (natsConnection *)nc, subject);
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
    }
    return sub;
}

void *avant_nats_queue_subscribe(void *nc, const char *subject, const char *queue) {
    if (!nc || !nats_token_ok(subject, 1) || !nats_token_ok(queue, 0)) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    natsSubscription *sub = NULL;
    natsStatus s = natsConnection_QueueSubscribeSync(&sub, (natsConnection *)nc, subject, queue);
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
    }
    return sub;
}

void *avant_nats_next_msg_nowait(void *sub) {
    if (!sub) return NULL;
    natsMsg *msg = NULL;
    if (natsSubscription_NextMsg(&msg, (natsSubscription *)sub, 0) != NATS_OK) {
        return NULL;
    }
    return msg;
}

void *avant_nats_next_msg(void *sub, int64_t timeout_ms) {
    if (!sub || timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return NULL;
    }
    natsMsg *msg = NULL;
    natsStatus s = natsSubscription_NextMsg(&msg, (natsSubscription *)sub, timeout_ms);
    if (s != NATS_OK) {
        set_err(s);
        return NULL;
    }
    return msg;
}

int32_t avant_nats_unsubscribe(void *sub) {
    natsStatus s = natsSubscription_Unsubscribe((natsSubscription *)sub);
    if (s != NATS_OK) {
        set_err(s);
        return (int32_t)s;
    }
    return 0;
}

void avant_nats_sub_destroy(void *sub) {
    if (sub) natsSubscription_Destroy((natsSubscription *)sub);
}

int32_t avant_nats_flush(void *nc, int64_t timeout_ms) {
    if (timeout_ms < 0) {
        set_err(NATS_INVALID_ARG);
        return (int32_t)NATS_INVALID_ARG;
    }
    natsStatus s = (timeout_ms > 0)
        ? natsConnection_FlushTimeout((natsConnection *)nc, timeout_ms)
        : natsConnection_Flush((natsConnection *)nc);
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
