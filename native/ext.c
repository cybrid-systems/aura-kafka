/* aura-kafka native part (aura_ext ABI 1): a thin librdkafka binding.
 *
 * Exports (owner prefix "aura-kafka"):
 *   version        () -> String                 librdkafka version string
 *   consumer_new   (String String) -> Handle    conf "k=v" lines, topics "a,b"
 *   poll_msgs      (Handle Int Int) -> List     up to max messages, one vector each
 *                                               (see below); FIBER_AWARE: waits on the
 *                                               queue fd with wait_fd
 *   poll           (Handle Int Int) -> String   the same batch packed into one byte string
 *                                               (hosts without make_list / make_external_bytes)
 *   released       () -> Int                    messages destroyed by a payload release
 *   commit         (Handle) -> Int              synchronous commit of consumed offsets; BLOCKING
 *   producer_new   (String) -> Handle
 *   send           (Handle String Opaque Opaque) -> Int   topic key value (string, bytes or #f)
 *   flush          (Handle Int) -> Int          messages still queued after timeout-ms; BLOCKING
 *   delivered      (Handle) -> Int              delivery reports: ok
 *   failed         (Handle) -> Int              delivery reports: failed
 *   queue_fd       (Handle) -> Int              read end of the consumer's wake-up pipe
 *   mock_cluster   (Int) -> Handle              in-process mock cluster (tests, benchmarks)
 *   mock_bootstraps (Handle) -> String          its bootstrap.servers
 *   mock_topic     (Handle String Int) -> Int   create a topic with n partitions
 *
 * A handle is closed by c-close! (consumer_close + destroy, or flush + destroy).
 *
 * poll_msgs returns a list of #(err partition offset timestamp-ms topic key value).
 * value is the payload as zero-copy bytes (make_external_bytes): Aura reads
 * librdkafka's buffer in place and the host calls rd_kafka_message_destroy
 * from the release callback, exactly once, when the bytes value becomes
 * unreachable. key is a copied bytes value; a null key or value is #f; for
 * err != 0 value is the error string and the message is destroyed at once.
 *
 * poll returns one byte string:
 *   u32 count, then per message:
 *   i32 err, i32 partition, i64 offset, i64 timestamp-ms,
 *   u32 topic-len, topic, i32 key-len (-1 null), key, i32 value-len (-1 null), value
 * all big-endian. For err != 0 the value is the error string.
 *
 * It is the fallback for hosts older than aura#5841 / aura#5842: the batch
 * is copied once into one bytes value and split in Aura.
 */
#define _POSIX_C_SOURCE 200809L
#include "aura_ext.h"
#include <librdkafka/rdkafka.h>
#include <librdkafka/rdkafka_mock.h>
#include <errno.h>
#include <fcntl.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

const uint32_t aura_ext_abi = AURA_EXT_ABI;
const uint32_t aura_ext_value_abi = AURA_VALUE_ABI;
static const aura_host_api* g_host;

typedef struct kclient {
    rd_kafka_t* rk;
    rd_kafka_queue_t* queue; /* consumer only */
    int pipefd[2];
    int consumer;
    atomic_long delivered;
    atomic_long failed;
    /* 1 for the handle + 1 per zero-copy payload still alive: librdkafka
     * must not be destroyed while the application holds its messages. */
    atomic_long refs;
} kclient;

static aura_v errorf(const char* prefix, const char* detail) {
    char buf[600];
    snprintf(buf, sizeof buf, "aura-kafka: %s%s%s", prefix, detail ? ": " : "", detail ? detail : "");
    return g_host->make_error(buf);
}

/* conf text: one "key=value" per line; blank lines and # comments skipped */
static rd_kafka_conf_t* parse_conf(const char* text, size_t len, char* err, size_t errlen) {
    rd_kafka_conf_t* conf = rd_kafka_conf_new();
    char* copy = malloc(len + 1);
    char* save = 0;
    char* line;
    if (!copy) {
        rd_kafka_conf_destroy(conf);
        snprintf(err, errlen, "out of memory");
        return 0;
    }
    memcpy(copy, text, len);
    copy[len] = 0;
    for (line = strtok_r(copy, "\n", &save); line; line = strtok_r(0, "\n", &save)) {
        char* eq;
        while (*line == ' ' || *line == '\t')
            ++line;
        if (*line == 0 || *line == '#')
            continue;
        eq = strchr(line, '=');
        if (!eq) {
            snprintf(err, errlen, "conf line without '=': %s", line);
            free(copy);
            rd_kafka_conf_destroy(conf);
            return 0;
        }
        *eq = 0;
        if (rd_kafka_conf_set(conf, line, eq + 1, err, errlen) != RD_KAFKA_CONF_OK) {
            free(copy);
            rd_kafka_conf_destroy(conf);
            return 0;
        }
    }
    free(copy);
    return conf;
}

static void client_unref(kclient* k) {
    if (atomic_fetch_sub(&k->refs, 1) != 1)
        return;
    rd_kafka_destroy(k->rk);
    if (k->pipefd[0] >= 0)
        close(k->pipefd[0]);
    if (k->pipefd[1] >= 0)
        close(k->pipefd[1]);
    free(k);
}

/* c-close!: leave the group (or flush). rd_kafka_destroy waits for every
 * message the application still holds, so it runs when the last zero-copy
 * payload is released — here when none is alive. */
static void close_client(void* ptr) {
    kclient* k = (kclient*)ptr;
    if (!k)
        return;
    if (k->consumer) {
        if (k->queue)
            rd_kafka_queue_destroy(k->queue);
        k->queue = 0;
        rd_kafka_consumer_close(k->rk);
    } else {
        rd_kafka_flush(k->rk, 5000);
    }
    client_unref(k);
}

static kclient* client_arg(aura_v v) {
    void* p = 0;
    if (g_host->handle_ptr(v, &p) != 0)
        return 0;
    return (kclient*)p;
}

static aura_v k_version(const aura_v* args, size_t nargs) {
    (void)args;
    (void)nargs;
    const char* v = rd_kafka_version_str();
    return g_host->make_string(v, strlen(v));
}

static aura_v k_consumer_new(const aura_v* args, size_t nargs) {
    const char *conf_text, *topics_text;
    size_t conf_len, topics_len;
    char err[512];
    rd_kafka_conf_t* conf;
    kclient* k;
    rd_kafka_topic_partition_list_t* topics;
    char* copy;
    char *save = 0, *t;
    rd_kafka_resp_err_t rc;
    if (nargs != 2 || g_host->string_data(args[0], &conf_text, &conf_len) != 0)
        return errorf("consumer: expected conf text and topics", 0);
    {
        /* copy conf before the next host call invalidates the pointer */
        /* defaults first; a user line for the same key comes later and wins */
        static const char defaults[] = "enable.auto.commit=false\n";
        const size_t dlen = sizeof defaults - 1;
        char* c = malloc(dlen + conf_len + 1);
        if (!c)
            return errorf("consumer: out of memory", 0);
        memcpy(c, defaults, dlen);
        memcpy(c + dlen, conf_text, conf_len);
        conf_len += dlen;
        c[conf_len] = 0;
        if (g_host->string_data(args[1], &topics_text, &topics_len) != 0) {
            free(c);
            return errorf("consumer: topics must be a string", 0);
        }
        copy = malloc(topics_len + 1);
        if (!copy) {
            free(c);
            return errorf("consumer: out of memory", 0);
        }
        memcpy(copy, topics_text, topics_len);
        copy[topics_len] = 0;
        conf = parse_conf(c, conf_len, err, sizeof err);
        free(c);
    }
    if (!conf) {
        free(copy);
        return errorf("consumer conf", err);
    }
    k = calloc(1, sizeof *k);
    if (!k) {
        free(copy);
        rd_kafka_conf_destroy(conf);
        return errorf("consumer: out of memory", 0);
    }
    k->pipefd[0] = k->pipefd[1] = -1;
    atomic_init(&k->refs, 1);
    k->consumer = 1;
    k->rk = rd_kafka_new(RD_KAFKA_CONSUMER, conf, err, sizeof err);
    if (!k->rk) {
        free(copy);
        free(k);
        return errorf("consumer", err);
    }
    rd_kafka_poll_set_consumer(k->rk);
    topics = rd_kafka_topic_partition_list_new(4);
    for (t = strtok_r(copy, ",", &save); t; t = strtok_r(0, ",", &save))
        if (*t)
            rd_kafka_topic_partition_list_add(topics, t, RD_KAFKA_PARTITION_UA);
    free(copy);
    rc = rd_kafka_subscribe(k->rk, topics);
    rd_kafka_topic_partition_list_destroy(topics);
    if (rc != RD_KAFKA_RESP_ERR_NO_ERROR) {
        close_client(k);
        return errorf("subscribe", rd_kafka_err2str(rc));
    }
    k->queue = rd_kafka_queue_get_consumer(k->rk);
    if (pipe(k->pipefd) != 0) {
        close_client(k);
        return errorf("consumer: pipe failed", strerror(errno));
    }
    fcntl(k->pipefd[0], F_SETFL, fcntl(k->pipefd[0], F_GETFL) | O_NONBLOCK);
    fcntl(k->pipefd[1], F_SETFL, fcntl(k->pipefd[1], F_GETFL) | O_NONBLOCK);
    rd_kafka_queue_io_event_enable(k->queue, k->pipefd[1], "1", 1);
    return g_host->make_handle(k, close_client);
}

static void drain_pipe(int fd) {
    char buf[64];
    while (read(fd, buf, sizeof buf) > 0) {
    }
}

typedef struct outbuf {
    unsigned char* p;
    size_t len, cap;
    int oom;
} outbuf;

static void put(outbuf* o, const void* src, size_t n) {
    if (o->oom)
        return;
    if (o->len + n > o->cap) {
        size_t cap = o->cap ? o->cap * 2 : 4096;
        unsigned char* np;
        while (cap < o->len + n)
            cap *= 2;
        np = realloc(o->p, cap);
        if (!np) {
            o->oom = 1;
            return;
        }
        o->p = np;
        o->cap = cap;
    }
    memcpy(o->p + o->len, src, n);
    o->len += n;
}

static void put32(outbuf* o, uint32_t v) {
    unsigned char b[4] = {(unsigned char)(v >> 24), (unsigned char)(v >> 16), (unsigned char)(v >> 8),
                          (unsigned char)v};
    put(o, b, 4);
}

static void put64(outbuf* o, uint64_t v) {
    put32(o, (uint32_t)(v >> 32));
    put32(o, (uint32_t)v);
}

static void put_blob(outbuf* o, const void* data, size_t len, int null) {
    if (null) {
        put32(o, 0xffffffffu);
        return;
    }
    put32(o, (uint32_t)len);
    put(o, data, len);
}

/* Up to max messages from the consumer queue, waiting up to timeout-ms on
 * the wake-up pipe. Returns 0 and fills *out / *count, or -1 with *err set. */
static int fetch_batch(const aura_v* args, size_t nargs, const char* who, rd_kafka_message_t*** out,
                       ssize_t* count, aura_v* err) {
    kclient* k;
    int64_t max = 0, timeout = 0;
    rd_kafka_message_t** msgs;
    ssize_t n;
    if (nargs != 3 || !(k = client_arg(args[0])) || !k->consumer || g_host->as_int(args[1], &max) != 0 ||
        g_host->as_int(args[2], &timeout) != 0 || max < 1) {
        *err = errorf(who, "expected consumer, max >= 1, timeout-ms");
        return -1;
    }
    if (max > 100000)
        max = 100000;
    msgs = malloc(sizeof *msgs * (size_t)max);
    if (!msgs) {
        *err = errorf(who, "out of memory");
        return -1;
    }
    /* Drain the wake-up pipe before looking at the queue: librdkafka writes
     * it when the queue goes from empty to non-empty, so a message that
     * lands after this read writes it again and wait_fd sees it. */
    drain_pipe(k->pipefd[0]);
    n = rd_kafka_consume_batch_queue(k->queue, 0, msgs, (size_t)max);
    if (n == 0 && timeout != 0) {
        int rc = g_host->wait_fd(k->pipefd[0], AURA_EXT_FD_READ, timeout);
        if (rc == AURA_EXT_ECANCELED) {
            free(msgs);
            *err = errorf(who, "cancelled");
            return -1;
        }
        drain_pipe(k->pipefd[0]);
        n = rd_kafka_consume_batch_queue(k->queue, 0, msgs, (size_t)max);
    }
    if (n < 0) {
        free(msgs);
        *err = errorf(who, rd_kafka_err2str(rd_kafka_last_error()));
        return -1;
    }
    *out = msgs;
    *count = n;
    return 0;
}

static atomic_long g_released;

typedef struct payload_ref {
    rd_kafka_message_t* m;
    kclient* k;
} payload_ref;

static void release_message(void* cookie) {
    payload_ref* r = (payload_ref*)cookie;
    rd_kafka_message_destroy(r->m);
    atomic_fetch_add(&g_released, 1);
    client_unref(r->k);
    free(r);
}

static int has_zero_copy(void) {
    return g_host->size >= offsetof(aura_host_api, make_list) + sizeof(void*) && g_host->make_list != 0 &&
           g_host->make_vector != 0 && g_host->make_external_bytes != 0;
}

/* One message as #(err partition offset timestamp topic key value). Takes
 * ownership of m: the payload's release destroys it, or it is destroyed here. */
static aura_v message_vector(kclient* k, rd_kafka_message_t* m) {
    aura_v f[7];
    rd_kafka_timestamp_type_t tstype;
    const char* topic = m->rkt ? rd_kafka_topic_name(m->rkt) : "";
    f[0] = g_host->make_int((int64_t)m->err);
    f[1] = g_host->make_int((int64_t)m->partition);
    f[2] = g_host->make_int((int64_t)m->offset);
    f[3] = g_host->make_int((int64_t)rd_kafka_message_timestamp(m, &tstype));
    f[4] = g_host->make_string(topic, strlen(topic));
    f[5] = m->key ? g_host->make_bytes((const uint8_t*)m->key, m->key_len) : (aura_v)AURA_V_FALSE;
    if (m->err) {
        const char* es = rd_kafka_message_errstr(m);
        f[6] = g_host->make_string(es, strlen(es));
        rd_kafka_message_destroy(m);
    } else if (m->payload == 0) {
        f[6] = (aura_v)AURA_V_FALSE;
        rd_kafka_message_destroy(m);
    } else {
        payload_ref* r = malloc(sizeof *r);
        if (r == 0) {
            f[6] = g_host->make_bytes((const uint8_t*)m->payload, m->len);
            rd_kafka_message_destroy(m);
        } else {
            r->m = m;
            r->k = k;
            atomic_fetch_add(&k->refs, 1);
            /* make_external_bytes calls release(r) itself when it fails. */
            f[6] = g_host->make_external_bytes((const uint8_t*)m->payload, m->len, release_message, r);
        }
    }
    return g_host->make_vector(f, 7);
}

static aura_v k_poll_msgs(const aura_v* args, size_t nargs) {
    rd_kafka_message_t** msgs = 0;
    ssize_t n = 0, i;
    aura_v err = 0;
    aura_v* rows;
    aura_v result;
    if (!has_zero_copy())
        return errorf("poll_msgs", "host has no make_list / make_external_bytes (needs aura >= 0.3.9)");
    if (fetch_batch(args, nargs, "poll_msgs", &msgs, &n, &err) != 0)
        return err;
    rows = malloc(sizeof *rows * (size_t)(n > 0 ? n : 1));
    if (!rows) {
        for (i = 0; i < n; ++i)
            rd_kafka_message_destroy(msgs[i]);
        free(msgs);
        return errorf("poll_msgs", "out of memory");
    }
    for (i = 0; i < n; ++i)
        rows[i] = message_vector(client_arg(args[0]), msgs[i]);
    free(msgs);
    result = g_host->make_list(rows, (size_t)n);
    free(rows);
    return result;
}

static aura_v k_released(const aura_v* args, size_t nargs) {
    (void)args;
    (void)nargs;
    return g_host->make_int((int64_t)atomic_load(&g_released));
}

static aura_v k_zero_copy(const aura_v* args, size_t nargs) {
    (void)args;
    (void)nargs;
    return g_host->make_int(has_zero_copy());
}

static aura_v k_poll(const aura_v* args, size_t nargs) {
    rd_kafka_message_t** msgs = 0;
    ssize_t n = 0, i;
    outbuf o = {0, 0, 0, 0};
    aura_v result;
    aura_v err = 0;
    if (fetch_batch(args, nargs, "poll", &msgs, &n, &err) != 0)
        return err;
    put32(&o, (uint32_t)n);
    for (i = 0; i < n; ++i) {
        rd_kafka_message_t* m = msgs[i];
        const char* topic = m->rkt ? rd_kafka_topic_name(m->rkt) : "";
        rd_kafka_timestamp_type_t tstype;
        int64_t ts = rd_kafka_message_timestamp(m, &tstype);
        put32(&o, (uint32_t)m->err);
        put32(&o, (uint32_t)m->partition);
        put64(&o, (uint64_t)m->offset);
        put64(&o, (uint64_t)ts);
        put_blob(&o, topic, strlen(topic), 0);
        put_blob(&o, m->key, m->key_len, m->key == 0);
        if (m->err) {
            const char* es = rd_kafka_message_errstr(m);
            put_blob(&o, es, strlen(es), 0);
        } else {
            put_blob(&o, m->payload, m->len, m->payload == 0);
        }
        rd_kafka_message_destroy(m);
    }
    free(msgs);
    if (o.oom) {
        free(o.p);
        return errorf("poll: out of memory", 0);
    }
    /* A byte string, so hosts without first-class make_bytes read it too;
     * Aura turns it into bytes. */
    result = g_host->make_string((const char*)o.p, o.len);
    free(o.p);
    return result;
}

static aura_v k_commit(const aura_v* args, size_t nargs) {
    kclient* k;
    rd_kafka_resp_err_t rc;
    if (nargs != 1 || !(k = client_arg(args[0])) || !k->consumer)
        return errorf("commit: expected a consumer", 0);
    rc = rd_kafka_commit(k->rk, 0, 0);
    if (rc == RD_KAFKA_RESP_ERR__NO_OFFSET)
        return g_host->make_int(0);
    if (rc != RD_KAFKA_RESP_ERR_NO_ERROR)
        return errorf("commit", rd_kafka_err2str(rc));
    return g_host->make_int(0);
}

static void dr_cb(rd_kafka_t* rk, const rd_kafka_message_t* m, void* opaque) {
    kclient* k = (kclient*)opaque;
    (void)rk;
    if (m->err)
        atomic_fetch_add(&k->failed, 1);
    else
        atomic_fetch_add(&k->delivered, 1);
}

static aura_v k_producer_new(const aura_v* args, size_t nargs) {
    const char* conf_text;
    size_t conf_len;
    char err[512];
    rd_kafka_conf_t* conf;
    kclient* k;
    if (nargs != 1 || g_host->string_data(args[0], &conf_text, &conf_len) != 0)
        return errorf("producer: expected conf text", 0);
    conf = parse_conf(conf_text, conf_len, err, sizeof err);
    if (!conf)
        return errorf("producer conf", err);
    k = calloc(1, sizeof *k);
    if (!k) {
        rd_kafka_conf_destroy(conf);
        return errorf("producer: out of memory", 0);
    }
    k->pipefd[0] = k->pipefd[1] = -1;
    atomic_init(&k->refs, 1);
    rd_kafka_conf_set_dr_msg_cb(conf, dr_cb);
    rd_kafka_conf_set_opaque(conf, k);
    k->rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, err, sizeof err);
    if (!k->rk) {
        free(k);
        return errorf("producer", err);
    }
    return g_host->make_handle(k, close_client);
}

/* send flags (kafka.aura sets them): a null key/value travels as "" plus
 * its NULL bit; a bytes key/value travels hex-encoded plus its HEX bit,
 * because the host cannot view an Aura bytes value yet (aura#5842). */
enum { SEND_KEY_NULL = 1, SEND_KEY_HEX = 2, SEND_VAL_NULL = 4, SEND_VAL_HEX = 8 };

static int hexval(int c) {
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return c - 'a' + 10;
    if (c >= 'A' && c <= 'F')
        return c - 'A' + 10;
    return -1;
}

/* copy (or hex-decode) one argument string; the copy outlives later host calls */
static int copy_part(aura_v v, int hex, char** out, size_t* out_len) {
    const char* p;
    size_t n, i;
    if (g_host->string_data(v, &p, &n) != 0 || (hex && n % 2 != 0))
        return -1;
    *out_len = hex ? n / 2 : n;
    *out = malloc(*out_len ? *out_len : 1);
    if (!*out)
        return -1;
    if (!hex) {
        memcpy(*out, p, n);
        return 0;
    }
    for (i = 0; i < *out_len; ++i) {
        int hi = hexval((unsigned char)p[2 * i]), lo = hexval((unsigned char)p[2 * i + 1]);
        if (hi < 0 || lo < 0) {
            free(*out);
            *out = 0;
            return -1;
        }
        (*out)[i] = (char)(hi << 4 | lo);
    }
    return 0;
}

static aura_v k_send(const aura_v* args, size_t nargs) {
    kclient* k;
    const char* topic_p;
    size_t topic_len, kl = 0, vl = 0;
    char topic[256];
    char *kp = 0, *vp = 0;
    int64_t flags;
    rd_kafka_resp_err_t rc;
    int tries;
    if (nargs != 5 || !(k = client_arg(args[0])) || k->consumer ||
        g_host->string_data(args[1], &topic_p, &topic_len) != 0 || topic_len == 0 ||
        topic_len >= sizeof topic || g_host->as_int(args[4], &flags) != 0)
        return errorf("send: expected producer, topic, key, value, flags", 0);
    memcpy(topic, topic_p, topic_len);
    topic[topic_len] = 0;
    if ((!(flags & SEND_KEY_NULL) && copy_part(args[2], (flags & SEND_KEY_HEX) != 0, &kp, &kl) != 0) ||
        (!(flags & SEND_VAL_NULL) && copy_part(args[3], (flags & SEND_VAL_HEX) != 0, &vp, &vl) != 0)) {
        free(kp);
        return errorf("send: bad key or value", 0);
    }
    for (tries = 0;; ++tries) {
        rc = rd_kafka_producev(k->rk, RD_KAFKA_V_TOPIC(topic), RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
                               RD_KAFKA_V_KEY(kp, kl), RD_KAFKA_V_VALUE(vp, vl), RD_KAFKA_V_END);
        if (rc != RD_KAFKA_RESP_ERR__QUEUE_FULL || tries >= 100)
            break;
        rd_kafka_poll(k->rk, 10); /* serve delivery reports, make room */
    }
    free(kp);
    free(vp);
    rd_kafka_poll(k->rk, 0);
    if (rc != RD_KAFKA_RESP_ERR_NO_ERROR)
        return errorf("send", rd_kafka_err2str(rc));
    return g_host->make_int(0);
}

static aura_v k_flush(const aura_v* args, size_t nargs) {
    kclient* k;
    int64_t timeout = 0;
    if (nargs != 2 || !(k = client_arg(args[0])) || k->consumer || g_host->as_int(args[1], &timeout) != 0)
        return errorf("flush: expected producer and timeout-ms", 0);
    rd_kafka_flush(k->rk, (int)timeout);
    return g_host->make_int(rd_kafka_outq_len(k->rk));
}

static aura_v k_delivered(const aura_v* args, size_t nargs) {
    kclient* k;
    if (nargs != 1 || !(k = client_arg(args[0])))
        return errorf("delivered: expected a producer", 0);
    rd_kafka_poll(k->rk, 0);
    return g_host->make_int(atomic_load(&k->delivered));
}

static aura_v k_failed(const aura_v* args, size_t nargs) {
    kclient* k;
    if (nargs != 1 || !(k = client_arg(args[0])))
        return errorf("failed: expected a producer", 0);
    rd_kafka_poll(k->rk, 0);
    return g_host->make_int(atomic_load(&k->failed));
}

static aura_v k_queue_fd(const aura_v* args, size_t nargs) {
    kclient* k;
    if (nargs != 1 || !(k = client_arg(args[0])) || !k->consumer)
        return errorf("queue_fd: expected a consumer", 0);
    return g_host->make_int(k->pipefd[0]);
}

typedef struct kmock {
    rd_kafka_t* rk;
    rd_kafka_mock_cluster_t* mc;
} kmock;

static void close_mock(void* ptr) {
    kmock* m = (kmock*)ptr;
    if (!m)
        return;
    if (m->mc)
        rd_kafka_mock_cluster_destroy(m->mc);
    if (m->rk)
        rd_kafka_destroy(m->rk);
    free(m);
}

static aura_v k_mock_cluster(const aura_v* args, size_t nargs) {
    int64_t brokers = 0;
    char err[512];
    kmock* m;
    rd_kafka_conf_t* conf;
    if (nargs != 1 || g_host->as_int(args[0], &brokers) != 0 || brokers < 1 || brokers > 16)
        return errorf("mock_cluster: expected 1..16 brokers", 0);
    m = calloc(1, sizeof *m);
    if (!m)
        return errorf("mock_cluster: out of memory", 0);
    conf = rd_kafka_conf_new();
    /* the handle only hosts the cluster: no bootstrap.servers warning */
    rd_kafka_conf_set(conf, "log_level", "3", err, sizeof err);
    m->rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, err, sizeof err);
    if (!m->rk) {
        free(m);
        return errorf("mock_cluster", err);
    }
    m->mc = rd_kafka_mock_cluster_new(m->rk, (int)brokers);
    if (!m->mc) {
        close_mock(m);
        return errorf("mock_cluster: create failed", 0);
    }
    return g_host->make_handle(m, close_mock);
}

static kmock* mock_arg(aura_v v) {
    void* p = 0;
    if (g_host->handle_ptr(v, &p) != 0)
        return 0;
    return (kmock*)p;
}

static aura_v k_mock_bootstraps(const aura_v* args, size_t nargs) {
    kmock* m;
    const char* b;
    if (nargs != 1 || !(m = mock_arg(args[0])))
        return errorf("mock_bootstraps: expected a mock cluster", 0);
    b = rd_kafka_mock_cluster_bootstraps(m->mc);
    return g_host->make_string(b, strlen(b));
}

static aura_v k_mock_topic(const aura_v* args, size_t nargs) {
    kmock* m;
    const char* t;
    size_t tl;
    int64_t parts = 0;
    char topic[256];
    rd_kafka_resp_err_t rc;
    if (nargs != 3 || !(m = mock_arg(args[0])) || g_host->string_data(args[1], &t, &tl) != 0 ||
        tl >= sizeof topic || g_host->as_int(args[2], &parts) != 0 || parts < 1)
        return errorf("mock_topic: expected mock cluster, topic, partitions", 0);
    memcpy(topic, t, tl);
    topic[tl] = 0;
    rc = rd_kafka_mock_topic_create(m->mc, topic, (int)parts, 1);
    if (rc != RD_KAFKA_RESP_ERR_NO_ERROR)
        return errorf("mock_topic", rd_kafka_err2str(rc));
    return g_host->make_int(0);
}

/* Tests: make the next cnt protocol requests of api_key fail with error-code.
 * Produce is api_key 0; NOT_LEADER_OR_FOLLOWER is 6. Used by the idempotence
 * test to force producer retries. */
static aura_v k_mock_push_errors(const aura_v* args, size_t nargs) {
    kmock* m;
    int64_t api_key = 0, count = 0, code = 0, i;
    if (nargs != 4 || !(m = mock_arg(args[0])) || g_host->as_int(args[1], &api_key) != 0 ||
        g_host->as_int(args[2], &count) != 0 || g_host->as_int(args[3], &code) != 0 || count < 1 ||
        count > 1000)
        return errorf("mock_push_errors: expected mock cluster, api-key, count 1..1000, error-code", 0);
    for (i = 0; i < count; ++i)
        rd_kafka_mock_push_request_errors(m->mc, (int16_t)api_key, 1, (rd_kafka_resp_err_t)code);
    return g_host->make_int(0);
}

static void publish(void (*reg)(const aura_prim_desc*), const char* name, const char* sig, uint32_t effects,
                    uint32_t flags, aura_v (*fn)(const aura_v*, size_t)) {
    aura_prim_desc d;
    d.name = name;
    d.sig = sig;
    d.effects = effects;
    d.flags = flags;
    d.fn = fn;
    reg(&d);
}

int aura_ext_init(const aura_host_api* host, void (*reg)(const aura_prim_desc*)) {
    /* Hosts before make_external_bytes / make_vector / make_list (aura < 0.3.9)
     * have a shorter table: require only what the packed path uses (up to
     * offload); poll_msgs checks the newer fields itself (has_zero_copy). */
    if (!host || !reg || host->size < offsetof(aura_host_api, offload) + sizeof(void*))
        return 1;
    g_host = host;
    publish(reg, "version", "() -> String", 0, AURA_EXT_PURE, k_version);
    publish(reg, "consumer_new", "(String String) -> Handle:kafka", AURA_EXT_EFFECT_NETWORK, 0, k_consumer_new);
    publish(reg, "poll_msgs", "(Handle:kafka Int Int) -> List", AURA_EXT_EFFECT_NETWORK, AURA_EXT_FIBER_AWARE,
            k_poll_msgs);
    publish(reg, "released", "() -> Int", 0, 0, k_released);
    publish(reg, "zero_copy", "() -> Int", 0, AURA_EXT_PURE, k_zero_copy);
    publish(reg, "poll", "(Handle:kafka Int Int) -> String", AURA_EXT_EFFECT_NETWORK, AURA_EXT_FIBER_AWARE,
            k_poll);
    publish(reg, "commit", "(Handle:kafka) -> Int", AURA_EXT_EFFECT_NETWORK, AURA_EXT_BLOCKING, k_commit);
    publish(reg, "producer_new", "(String) -> Handle:kafka", AURA_EXT_EFFECT_NETWORK, 0, k_producer_new);
    publish(reg, "send", "(Handle:kafka String String String Int) -> Int", AURA_EXT_EFFECT_NETWORK, 0, k_send);
    publish(reg, "flush", "(Handle:kafka Int) -> Int", AURA_EXT_EFFECT_NETWORK, AURA_EXT_BLOCKING, k_flush);
    publish(reg, "delivered", "(Handle:kafka) -> Int", 0, 0, k_delivered);
    publish(reg, "failed", "(Handle:kafka) -> Int", 0, 0, k_failed);
    publish(reg, "queue_fd", "(Handle:kafka) -> Int", 0, 0, k_queue_fd);
    publish(reg, "mock_cluster", "(Int) -> Handle:kafka-mock", 0, 0, k_mock_cluster);
    publish(reg, "mock_bootstraps", "(Handle:kafka-mock) -> String", 0, 0, k_mock_bootstraps);
    publish(reg, "mock_topic", "(Handle:kafka-mock String Int) -> Int", 0, 0, k_mock_topic);
    publish(reg, "mock_push_errors", "(Handle:kafka-mock Int Int Int) -> Int", 0, 0, k_mock_push_errors);
    return 0;
}
