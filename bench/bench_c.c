// Equivalent C reference benchmark using libnats directly.
#define _POSIX_C_SOURCE 200809L
#include <nats/nats.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static double now_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}

static long read_vmhwm_kib(void) {
    FILE *f = fopen("/proc/self/status", "r");
    if (!f) return 0;
    char line[256];
    long kib = 0;
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, "VmHWM:", 6) == 0) {
            sscanf(line + 6, "%ld", &kib);
            break;
        }
    }
    fclose(f);
    return kib;
}

static const char *PAYLOAD = "0123456789abcdef0123456789abcdef";

typedef struct {
    natsConnection *nc;
    int n;
    int tid;
} PubArgs;

static void *ps_pub_worker(void *arg) {
    PubArgs *a = (PubArgs *)arg;
    for (int i = 0; i < a->n; i++) {
        natsConnection_Publish(a->nc, "bench.cps", PAYLOAD, 32);
    }
    natsConnection_FlushTimeout(a->nc, 5000);
    return NULL;
}

typedef struct {
    natsConnection *nc;
    natsSubscription *sub;
    int n;
} RespArgs;

static void *rr_resp_worker(void *arg) {
    RespArgs *a = (RespArgs *)arg;
    for (int i = 0; i < a->n; i++) {
        natsMsg *m = NULL;
        if (natsSubscription_NextMsg(&m, a->sub, 5000) == NATS_OK && m) {
            natsConnection_Publish(a->nc, natsMsg_GetReply(m), PAYLOAD, 32);
            natsMsg_Destroy(m);
        }
    }
    return NULL;
}

static void *mt_pub_worker(void *arg) {
    PubArgs *a = (PubArgs *)arg;
    char subj[32];
    snprintf(subj, sizeof(subj), "bench.cmt.%d", a->tid);
    for (int i = 0; i < a->n; i++) {
        natsConnection_Publish(a->nc, subj, PAYLOAD, 32);
    }
    return NULL;
}

int main(void) {
    const char *url = getenv("NATS_URL");
    if (!url) url = "nats://127.0.0.1:4222";
    int n_pub = getenv("BENCH_PUB") ? atoi(getenv("BENCH_PUB")) : 200000;
    int n_pubsub = getenv("BENCH_PUBSUB") ? atoi(getenv("BENCH_PUBSUB")) : 50000;
    int n_req = getenv("BENCH_REQ") ? atoi(getenv("BENCH_REQ")) : 5000;
    int n_mt = getenv("BENCH_MT") ? atoi(getenv("BENCH_MT")) : 50000;

    natsConnection *nc = NULL;
    if (natsConnection_ConnectTo(&nc, url) != NATS_OK) {
        fprintf(stderr, "connect failed\n");
        return 1;
    }

    for (int i = 0; i < 1000; i++) {
        natsConnection_Publish(nc, "bench.cwarm", PAYLOAD, 32);
    }
    natsConnection_FlushTimeout(nc, 5000);

    double t0 = now_sec();
    for (int i = 0; i < n_pub; i++) {
        natsConnection_Publish(nc, "bench.cpub", PAYLOAD, 32);
    }
    natsConnection_FlushTimeout(nc, 5000);
    double dt_pub = now_sec() - t0;
    long ops_pub = (long)((double)n_pub / dt_pub);

    natsSubscription *sub = NULL;
    natsConnection_SubscribeSync(&sub, nc, "bench.cps");
    natsConnection_FlushTimeout(nc, 5000);
    pthread_t pt;
    PubArgs pa = { nc, n_pubsub, 0 };
    double t1 = now_sec();
    pthread_create(&pt, NULL, ps_pub_worker, &pa);
    for (int i = 0; i < n_pubsub; i++) {
        natsMsg *m = NULL;
        if (natsSubscription_NextMsg(&m, sub, 5000) == NATS_OK && m) natsMsg_Destroy(m);
    }
    pthread_join(pt, NULL);
    double dt_ps = now_sec() - t1;
    long ops_ps = (long)((double)n_pubsub / dt_ps);
    natsSubscription_Destroy(sub);

    natsSubscription *rsub = NULL;
    natsConnection_SubscribeSync(&rsub, nc, "bench.crr");
    natsConnection_FlushTimeout(nc, 5000);
    pthread_t rt;
    RespArgs ra = { nc, rsub, n_req };
    pthread_create(&rt, NULL, rr_resp_worker, &ra);
    double t2 = now_sec();
    for (int i = 0; i < n_req; i++) {
        natsMsg *rep = NULL;
        if (natsConnection_Request(&rep, nc, "bench.crr", PAYLOAD, 32, 5000) == NATS_OK && rep) {
            natsMsg_Destroy(rep);
        }
    }
    double dt_rr = now_sec() - t2;
    long ops_rr = (long)((double)n_req / dt_rr);
    pthread_join(rt, NULL);
    natsSubscription_Destroy(rsub);

    pthread_t th[8];
    PubArgs ma[8];
    double t3 = now_sec();
    for (int tid = 0; tid < 8; tid++) {
        ma[tid].nc = nc;
        ma[tid].n = n_mt;
        ma[tid].tid = tid;
        pthread_create(&th[tid], NULL, mt_pub_worker, &ma[tid]);
    }
    for (int tid = 0; tid < 8; tid++) pthread_join(th[tid], NULL);
    natsConnection_FlushTimeout(nc, 5000);
    double dt_mt = now_sec() - t3;
    long ops_mt = (long)((double)(8L * n_mt) / dt_mt);

    natsConnection_Close(nc);
    natsConnection_Destroy(nc);
    long rss = read_vmhwm_kib();
    printf("C pub=%ld pubsub=%ld req_reply=%ld mt8_pub=%ld rss_kib=%ld\n",
           ops_pub, ops_ps, ops_rr, ops_mt, rss);
    return 0;
}
