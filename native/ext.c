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
static int copy_string_arg(aura_v v, char** out, size_t* len);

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
        g_host->as_int(args[4], &flags) != 0)
        return errorf("send: expected producer, topic, key, value, flags", 0);
    if (g_host->string_data(args[1], &topic_p, &topic_len) != 0 || topic_len == 0 ||
        topic_len >= sizeof topic)
        return errorf("send: bad topic", 0);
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
    char* t = 0;
    size_t tl = 0;
    int64_t parts = 0;
    char topic[256];
    rd_kafka_resp_err_t rc;
    if (nargs != 3 || !(m = mock_arg(args[0])) || g_host->as_int(args[2], &parts) != 0 || parts < 1)
        return errorf("mock_topic: expected mock cluster, topic, partitions", 0);
    if (copy_string_arg(args[1], &t, &tl) != 0 || tl == 0 || tl >= sizeof topic) {
        free(t);
        return errorf("mock_topic: bad topic", 0);
    }
    memcpy(topic, t, tl);
    topic[tl] = 0;
    free(t);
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

/* ── admin client (issue #12): create/alter/describe config, groups ───── */

typedef struct kadmin {
    rd_kafka_t* rk;
    rd_kafka_queue_t* queue;
} kadmin;

static void close_admin(void* ptr) {
    kadmin* a = (kadmin*)ptr;
    if (!a)
        return;
    if (a->queue)
        rd_kafka_queue_destroy(a->queue);
    if (a->rk)
        rd_kafka_destroy(a->rk);
    free(a);
}

static kadmin* admin_arg(aura_v v) {
    void* p = 0;
    if (g_host->handle_ptr(v, &p) != 0)
        return 0;
    return (kadmin*)p;
}

static aura_v k_admin_new(const aura_v* args, size_t nargs) {
    const char* conf_text;
    size_t conf_len;
    char err[512];
    rd_kafka_conf_t* conf;
    kadmin* a;
    if (nargs != 1 || g_host->string_data(args[0], &conf_text, &conf_len) != 0)
        return errorf("admin: expected conf text", 0);
    conf = parse_conf(conf_text, conf_len, err, sizeof err);
    if (!conf)
        return errorf("admin conf", err);
    a = calloc(1, sizeof *a);
    if (!a) {
        rd_kafka_conf_destroy(conf);
        return errorf("admin: out of memory", 0);
    }
    a->rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, err, sizeof err);
    if (!a->rk) {
        free(a);
        return errorf("admin", err);
    }
    a->queue = rd_kafka_queue_new(a->rk);
    if (!a->queue) {
        close_admin(a);
        return errorf("admin: queue failed", 0);
    }
    return g_host->make_handle(a, close_admin);
}

static rd_kafka_AdminOptions_t* admin_opts(kadmin* a, rd_kafka_admin_op_t op, int64_t timeout,
                                           char* err, size_t errlen) {
    rd_kafka_AdminOptions_t* o = rd_kafka_AdminOptions_new(a->rk, op);
    if (!o) {
        snprintf(err, errlen, "cannot create admin options");
        return 0;
    }
    if (rd_kafka_AdminOptions_set_request_timeout(o, (int)timeout, err, errlen) !=
        RD_KAFKA_RESP_ERR_NO_ERROR) {
        rd_kafka_AdminOptions_destroy(o);
        return 0;
    }
    return o;
}

/* poll the admin queue and turn an event-level failure into an aura error */
static rd_kafka_event_t* admin_wait(kadmin* a, int64_t timeout, const char* who, aura_v* err) {
    rd_kafka_event_t* ev;
    if (timeout < 0)
        timeout = 0;
    if (timeout > 600000)
        timeout = 600000;
    ev = rd_kafka_queue_poll(a->queue, (int)timeout);
    if (!ev) {
        *err = errorf(who, "timed out");
        return 0;
    }
    if (rd_kafka_event_error(ev) != RD_KAFKA_RESP_ERR_NO_ERROR) {
        *err = errorf(who, rd_kafka_event_error_string(ev));
        rd_kafka_event_destroy(ev);
        return 0;
    }
    return ev;
}

typedef int (*kv_cb)(void* ctx, const char* key, const char* value);
static int each_kv(const char* text, size_t len, kv_cb cb, void* ctx) {
    char* copy = malloc(len + 1);
    char* save = 0;
    char* line;
    if (!copy)
        return -1;
    memcpy(copy, text, len);
    copy[len] = 0;
    for (line = strtok_r(copy, "\n", &save); line; line = strtok_r(0, "\n", &save)) {
        char* eq;
        while (*line == ' ' || *line == '\t')
            ++line;
        if (*line == 0 || *line == '#')
            continue;
        eq = strchr(line, '=');
        if (!eq || eq == line) {
            free(copy);
            return -1;
        }
        *eq = 0;
        if (cb(ctx, line, eq + 1) != 0) {
            free(copy);
            return -1;
        }
    }
    free(copy);
    return 0;
}

static int newtopic_kv(void* ctx, const char* key, const char* value) {
    return rd_kafka_NewTopic_set_config((rd_kafka_NewTopic_t*)ctx, key, value) ==
                   RD_KAFKA_RESP_ERR_NO_ERROR
               ? 0
               : -1;
}

static int configresource_kv(void* ctx, const char* key, const char* value) {
    return rd_kafka_ConfigResource_set_config((rd_kafka_ConfigResource_t*)ctx, key, value);
}

static aura_v topic_result_rows(const rd_kafka_topic_result_t** results, size_t count) {
    aura_v* rows = malloc(sizeof *rows * (count ? count : 1));
    aura_v out;
    size_t i;
    if (!rows)
        return errorf("admin: out of memory", 0);
    for (i = 0; i < count; ++i) {
        aura_v f[3];
        const char* name = rd_kafka_topic_result_name(results[i]);
        const char* msg = rd_kafka_topic_result_error_string(results[i]);
        f[0] = g_host->make_int((int64_t)rd_kafka_topic_result_error(results[i]));
        f[1] = g_host->make_string(name ? name : "", name ? strlen(name) : 0);
        f[2] = g_host->make_string(msg ? msg : "", msg ? strlen(msg) : 0);
        rows[i] = g_host->make_vector(f, 3);
    }
    out = g_host->make_list(rows, count);
    free(rows);
    return out;
}

static int copy_string_arg(aura_v v, char** out, size_t* len) {
    const char* p;
    size_t n;
    char* c;
    if (g_host->string_data(v, &p, &n) != 0)
        return -1;
    c = malloc(n + 1);
    if (!c)
        return -1;
    memcpy(c, p, n);
    c[n] = 0;
    *out = c;
    *len = n;
    return 0;
}

static aura_v k_admin_create_topic(const aura_v* args, size_t nargs) {
    kadmin* a;
    char* topic_copy = 0;
    char* conf_copy = 0;
    size_t topic_len = 0, conf_len = 0;
    char topic[256];
    char err[512];
    int64_t parts = 0, repl = 0, timeout = 30000;
    rd_kafka_NewTopic_t* nt;
    rd_kafka_AdminOptions_t* opts;
    rd_kafka_event_t* ev;
    aura_v fail = 0;
    if (nargs != 6 || !(a = admin_arg(args[0])) || g_host->as_int(args[2], &parts) != 0 ||
        g_host->as_int(args[3], &repl) != 0 || g_host->as_int(args[5], &timeout) != 0 || parts < 1 ||
        repl < 1)
        return errorf("admin_create_topic: expected admin, topic, partitions, replication, conf, timeout",
                      0);
    if (copy_string_arg(args[1], &topic_copy, &topic_len) != 0 || topic_len == 0 ||
        topic_len >= sizeof topic || copy_string_arg(args[4], &conf_copy, &conf_len) != 0) {
        free(topic_copy);
        free(conf_copy);
        return errorf("admin_create_topic: bad topic or conf", 0);
    }
    memcpy(topic, topic_copy, topic_len);
    topic[topic_len] = 0;
    free(topic_copy);
    nt = rd_kafka_NewTopic_new(topic, (int)parts, (int)repl, err, sizeof err);
    if (!nt) {
        free(conf_copy);
        return errorf("admin_create_topic", err);
    }
    if (each_kv(conf_copy, conf_len, newtopic_kv, nt) != 0) {
        free(conf_copy);
        rd_kafka_NewTopic_destroy(nt);
        return errorf("admin_create_topic: bad topic config", 0);
    }
    free(conf_copy);
    opts = admin_opts(a, RD_KAFKA_ADMIN_OP_CREATETOPICS, timeout, err, sizeof err);
    if (!opts) {
        rd_kafka_NewTopic_destroy(nt);
        return errorf("admin_create_topic", err);
    }
    rd_kafka_CreateTopics(a->rk, &nt, 1, opts, a->queue);
    rd_kafka_NewTopic_destroy(nt);
    rd_kafka_AdminOptions_destroy(opts);
    ev = admin_wait(a, timeout, "admin_create_topic", &fail);
    if (!ev)
        return fail;
    if (rd_kafka_event_type(ev) != RD_KAFKA_EVENT_CREATETOPICS_RESULT) {
        rd_kafka_event_destroy(ev);
        return errorf("admin_create_topic: unexpected event", 0);
    } else {
        const rd_kafka_topic_result_t** results;
        size_t count = 0;
        aura_v out;
        results = rd_kafka_CreateTopics_result_topics(rd_kafka_event_CreateTopics_result(ev), &count);
        out = topic_result_rows(results, count);
        rd_kafka_event_destroy(ev);
        return out;
    }
}

static aura_v k_admin_delete_topic(const aura_v* args, size_t nargs) {
    kadmin* a;
    char* topic_copy = 0;
    size_t topic_len = 0;
    char topic[256];
    char err[512];
    int64_t timeout = 30000;
    rd_kafka_DeleteTopic_t* dt;
    rd_kafka_AdminOptions_t* opts;
    rd_kafka_event_t* ev;
    aura_v fail = 0;
    if (nargs != 3 || !(a = admin_arg(args[0])) || g_host->as_int(args[2], &timeout) != 0)
        return errorf("admin_delete_topic: expected admin, topic, timeout", 0);
    if (copy_string_arg(args[1], &topic_copy, &topic_len) != 0 || topic_len == 0 ||
        topic_len >= sizeof topic) {
        free(topic_copy);
        return errorf("admin_delete_topic: bad topic", 0);
    }
    memcpy(topic, topic_copy, topic_len);
    topic[topic_len] = 0;
    free(topic_copy);
    dt = rd_kafka_DeleteTopic_new(topic);
    if (!dt)
        return errorf("admin_delete_topic: out of memory", 0);
    opts = admin_opts(a, RD_KAFKA_ADMIN_OP_DELETETOPICS, timeout, err, sizeof err);
    if (!opts) {
        rd_kafka_DeleteTopic_destroy(dt);
        return errorf("admin_delete_topic", err);
    }
    rd_kafka_DeleteTopics(a->rk, &dt, 1, opts, a->queue);
    rd_kafka_DeleteTopic_destroy(dt);
    rd_kafka_AdminOptions_destroy(opts);
    ev = admin_wait(a, timeout, "admin_delete_topic", &fail);
    if (!ev)
        return fail;
    if (rd_kafka_event_type(ev) != RD_KAFKA_EVENT_DELETETOPICS_RESULT) {
        rd_kafka_event_destroy(ev);
        return errorf("admin_delete_topic: unexpected event", 0);
    } else {
        const rd_kafka_topic_result_t** results;
        size_t count = 0;
        aura_v out;
        results = rd_kafka_DeleteTopics_result_topics(rd_kafka_event_DeleteTopics_result(ev), &count);
        out = topic_result_rows(results, count);
        rd_kafka_event_destroy(ev);
        return out;
    }
}

static int resource_type_from(const char* s, size_t n, rd_kafka_ResourceType_t* out) {
    if (n == 5 && memcmp(s, "topic", 5) == 0)
        *out = RD_KAFKA_RESOURCE_TOPIC;
    else if (n == 5 && memcmp(s, "group", 5) == 0)
        *out = RD_KAFKA_RESOURCE_GROUP;
    else if (n == 6 && memcmp(s, "broker", 6) == 0)
        *out = RD_KAFKA_RESOURCE_BROKER;
    else
        return -1;
    return 0;
}

static const char* group_state_name(rd_kafka_consumer_group_state_t t) {
    switch (t) {
    case RD_KAFKA_CONSUMER_GROUP_STATE_PREPARING_REBALANCE:
        return "PreparingRebalance";
    case RD_KAFKA_CONSUMER_GROUP_STATE_COMPLETING_REBALANCE:
        return "CompletingRebalance";
    case RD_KAFKA_CONSUMER_GROUP_STATE_STABLE:
        return "Stable";
    case RD_KAFKA_CONSUMER_GROUP_STATE_DEAD:
        return "Dead";
    case RD_KAFKA_CONSUMER_GROUP_STATE_EMPTY:
        return "Empty";
    default:
        return "Unknown";
    }
}

static const char* resource_type_name(rd_kafka_ResourceType_t t) {
    switch (t) {
    case RD_KAFKA_RESOURCE_TOPIC:
        return "topic";
    case RD_KAFKA_RESOURCE_GROUP:
        return "group";
    case RD_KAFKA_RESOURCE_BROKER:
        return "broker";
    default:
        return "unknown";
    }
}

static aura_v config_resource_rows(const rd_kafka_ConfigResource_t** results, size_t count,
                                   int with_configs) {
    aura_v* rows = malloc(sizeof *rows * (count ? count : 1));
    size_t i;
    if (!rows)
        return errorf("admin: out of memory", 0);
    for (i = 0; i < count; ++i) {
        const rd_kafka_ConfigResource_t* res = results[i];
        const char* name = rd_kafka_ConfigResource_name(res);
        const char* msg = rd_kafka_ConfigResource_error_string(res);
        aura_v f[5];
        f[0] = g_host->make_int((int64_t)rd_kafka_ConfigResource_error(res));
        {
            const char* rt = resource_type_name(rd_kafka_ConfigResource_type(res));
            f[1] = g_host->make_string(rt, strlen(rt));
        }
        f[2] = g_host->make_string(name ? name : "", name ? strlen(name) : 0);
        if (with_configs) {
            size_t ccnt = 0, j;
            const rd_kafka_ConfigEntry_t** entries = rd_kafka_ConfigResource_configs(res, &ccnt);
            aura_v* crow = malloc(sizeof *crow * (ccnt ? ccnt : 1));
            if (!crow) {
                free(rows);
                return errorf("admin: out of memory", 0);
            }
            for (j = 0; j < ccnt; ++j) {
                const rd_kafka_ConfigEntry_t* e = entries[j];
                const char* en = rd_kafka_ConfigEntry_name(e);
                const char* ev = rd_kafka_ConfigEntry_value(e);
                aura_v c[6];
                c[0] = g_host->make_string(en ? en : "", en ? strlen(en) : 0);
                c[1] = g_host->make_string(ev ? ev : "", ev ? strlen(ev) : 0);
                c[2] = g_host->make_int((int64_t)rd_kafka_ConfigEntry_source(e));
                c[3] = g_host->make_int((int64_t)rd_kafka_ConfigEntry_is_default(e));
                c[4] = g_host->make_int((int64_t)rd_kafka_ConfigEntry_is_sensitive(e));
                c[5] = g_host->make_int((int64_t)rd_kafka_ConfigEntry_is_read_only(e));
                crow[j] = g_host->make_vector(c, 6);
            }
            f[3] = g_host->make_list(crow, ccnt);
            free(crow);
        } else {
            f[3] = (aura_v)AURA_V_FALSE;
        }
        f[4] = g_host->make_string(msg ? msg : "", msg ? strlen(msg) : 0);
        rows[i] = g_host->make_vector(f, 5);
    }
    {
        aura_v out = g_host->make_list(rows, count);
        free(rows);
        return out;
    }
}

static aura_v k_admin_alter_config(const aura_v* args, size_t nargs) {
    kadmin* a;
    char* type_copy = 0;
    char* name_copy = 0;
    char* conf_copy = 0;
    size_t type_len = 0, name_len = 0, conf_len = 0;
    char name[256];
    char err[512];
    rd_kafka_ResourceType_t rtype;
    int64_t timeout = 30000;
    rd_kafka_ConfigResource_t* res;
    rd_kafka_AdminOptions_t* opts;
    rd_kafka_event_t* ev;
    aura_v fail = 0;
    if (nargs != 5 || !(a = admin_arg(args[0])) || g_host->as_int(args[4], &timeout) != 0)
        return errorf("admin_alter_config: expected admin, resource-type, name, conf, timeout", 0);
    if (copy_string_arg(args[1], &type_copy, &type_len) != 0 ||
        copy_string_arg(args[2], &name_copy, &name_len) != 0 || name_len == 0 ||
        name_len >= sizeof name || copy_string_arg(args[3], &conf_copy, &conf_len) != 0 ||
        resource_type_from(type_copy, type_len, &rtype) != 0) {
        free(type_copy);
        free(name_copy);
        free(conf_copy);
        return errorf("admin_alter_config: bad resource or conf", 0);
    }
    memcpy(name, name_copy, name_len);
    name[name_len] = 0;
    free(type_copy);
    free(name_copy);
    res = rd_kafka_ConfigResource_new(rtype, name);
    if (!res)
        return errorf("admin_alter_config: out of memory", 0);
    if (each_kv(conf_copy, conf_len, configresource_kv, res) != 0) {
        free(conf_copy);
        rd_kafka_ConfigResource_destroy(res);
        return errorf("admin_alter_config: bad config", 0);
    }
    free(conf_copy);
    opts = admin_opts(a, RD_KAFKA_ADMIN_OP_ALTERCONFIGS, timeout, err, sizeof err);
    if (!opts) {
        rd_kafka_ConfigResource_destroy(res);
        return errorf("admin_alter_config", err);
    }
    rd_kafka_AlterConfigs(a->rk, &res, 1, opts, a->queue);
    rd_kafka_ConfigResource_destroy(res);
    rd_kafka_AdminOptions_destroy(opts);
    ev = admin_wait(a, timeout, "admin_alter_config", &fail);
    if (!ev)
        return fail;
    if (rd_kafka_event_type(ev) != RD_KAFKA_EVENT_ALTERCONFIGS_RESULT) {
        rd_kafka_event_destroy(ev);
        return errorf("admin_alter_config: unexpected event", 0);
    } else {
        const rd_kafka_ConfigResource_t** results;
        size_t count = 0;
        aura_v out;
        results = rd_kafka_AlterConfigs_result_resources(rd_kafka_event_AlterConfigs_result(ev), &count);
        out = config_resource_rows(results, count, 0);
        rd_kafka_event_destroy(ev);
        return out;
    }
}

static aura_v k_admin_describe_config(const aura_v* args, size_t nargs) {
    kadmin* a;
    char* type_copy = 0;
    char* name_copy = 0;
    size_t type_len = 0, name_len = 0;
    char name[256];
    char err[512];
    rd_kafka_ResourceType_t rtype;
    int64_t timeout = 30000;
    rd_kafka_ConfigResource_t* res;
    rd_kafka_AdminOptions_t* opts;
    rd_kafka_event_t* ev;
    aura_v fail = 0;
    if (nargs != 4 || !(a = admin_arg(args[0])) || g_host->as_int(args[3], &timeout) != 0)
        return errorf("admin_describe_config: expected admin, resource-type, name, timeout", 0);
    if (copy_string_arg(args[1], &type_copy, &type_len) != 0 ||
        copy_string_arg(args[2], &name_copy, &name_len) != 0 || name_len == 0 ||
        name_len >= sizeof name || resource_type_from(type_copy, type_len, &rtype) != 0) {
        free(type_copy);
        free(name_copy);
        return errorf("admin_describe_config: bad resource", 0);
    }
    memcpy(name, name_copy, name_len);
    name[name_len] = 0;
    free(type_copy);
    free(name_copy);
    res = rd_kafka_ConfigResource_new(rtype, name);
    if (!res)
        return errorf("admin_describe_config: out of memory", 0);
    opts = admin_opts(a, RD_KAFKA_ADMIN_OP_DESCRIBECONFIGS, timeout, err, sizeof err);
    if (!opts) {
        rd_kafka_ConfigResource_destroy(res);
        return errorf("admin_describe_config", err);
    }
    rd_kafka_DescribeConfigs(a->rk, &res, 1, opts, a->queue);
    rd_kafka_ConfigResource_destroy(res);
    rd_kafka_AdminOptions_destroy(opts);
    ev = admin_wait(a, timeout, "admin_describe_config", &fail);
    if (!ev)
        return fail;
    if (rd_kafka_event_type(ev) != RD_KAFKA_EVENT_DESCRIBECONFIGS_RESULT) {
        rd_kafka_event_destroy(ev);
        return errorf("admin_describe_config: unexpected event", 0);
    } else {
        const rd_kafka_ConfigResource_t** results;
        size_t count = 0;
        aura_v out;
        results =
            rd_kafka_DescribeConfigs_result_resources(rd_kafka_event_DescribeConfigs_result(ev), &count);
        out = config_resource_rows(results, count, 1);
        rd_kafka_event_destroy(ev);
        return out;
    }
}

static aura_v k_admin_list_groups(const aura_v* args, size_t nargs) {
    kadmin* a;
    char err[512];
    int64_t timeout = 30000;
    rd_kafka_AdminOptions_t* opts;
    rd_kafka_event_t* ev;
    aura_v fail = 0;
    if (nargs != 2 || !(a = admin_arg(args[0])) || g_host->as_int(args[1], &timeout) != 0)
        return errorf("admin_list_groups: expected admin, timeout", 0);
    opts = admin_opts(a, RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPS, timeout, err, sizeof err);
    if (!opts)
        return errorf("admin_list_groups", err);
    rd_kafka_ListConsumerGroups(a->rk, opts, a->queue);
    rd_kafka_AdminOptions_destroy(opts);
    ev = admin_wait(a, timeout, "admin_list_groups", &fail);
    if (!ev)
        return fail;
    if (rd_kafka_event_type(ev) != RD_KAFKA_EVENT_LISTCONSUMERGROUPS_RESULT) {
        rd_kafka_event_destroy(ev);
        return errorf("admin_list_groups: unexpected event", 0);
    } else {
        const rd_kafka_ConsumerGroupListing_t** groups;
        const rd_kafka_error_t** errors;
        size_t count = 0, ecount = 0, i;
        aura_v* rows;
        aura_v out;
        groups = rd_kafka_ListConsumerGroups_result_valid(rd_kafka_event_ListConsumerGroups_result(ev),
                                                          &count);
        errors =
            rd_kafka_ListConsumerGroups_result_errors(rd_kafka_event_ListConsumerGroups_result(ev), &ecount);
        rows = malloc(sizeof *rows * (count + ecount ? count + ecount : 1));
        if (!rows) {
            rd_kafka_event_destroy(ev);
            return errorf("admin_list_groups: out of memory", 0);
        }
        for (i = 0; i < count; ++i) {
            aura_v f[6];
            const char* id = rd_kafka_ConsumerGroupListing_group_id(groups[i]);
            f[0] = g_host->make_string(id ? id : "", id ? strlen(id) : 0);
            {
                const char* st = group_state_name(rd_kafka_ConsumerGroupListing_state(groups[i]));
                f[1] = g_host->make_string(st, strlen(st));
                f[2] = g_host->make_string("unknown", 7);
            }
            f[3] = g_host->make_int((int64_t)rd_kafka_ConsumerGroupListing_is_simple_consumer_group(groups[i]));
            f[4] = g_host->make_int(0);
            f[5] = g_host->make_string("", 0);
            rows[i] = g_host->make_vector(f, 6);
        }
        for (i = 0; i < ecount; ++i) {
            aura_v f[6];
            const char* s = rd_kafka_error_string(errors[i]);
            f[0] = g_host->make_string("", 0);
            f[1] = g_host->make_string("", 0);
            f[2] = g_host->make_string("", 0);
            f[3] = g_host->make_int(0);
            f[4] = g_host->make_int((int64_t)rd_kafka_error_code(errors[i]));
            f[5] = g_host->make_string(s ? s : "", s ? strlen(s) : 0);
            rows[count + i] = g_host->make_vector(f, 6);
        }
        out = g_host->make_list(rows, count + ecount);
        free(rows);
        rd_kafka_event_destroy(ev);
        return out;
    }
}

static aura_v k_admin_describe_group(const aura_v* args, size_t nargs) {
    kadmin* a;
    char* group_copy = 0;
    size_t group_len = 0;
    char group[256];
    char err[512];
    int64_t timeout = 30000;
    rd_kafka_AdminOptions_t* opts;
    rd_kafka_event_t* ev;
    aura_v fail = 0;
    if (nargs != 3 || !(a = admin_arg(args[0])) || g_host->as_int(args[2], &timeout) != 0)
        return errorf("admin_describe_group: expected admin, group, timeout", 0);
    if (copy_string_arg(args[1], &group_copy, &group_len) != 0 || group_len == 0 ||
        group_len >= sizeof group) {
        free(group_copy);
        return errorf("admin_describe_group: bad group", 0);
    }
    memcpy(group, group_copy, group_len);
    group[group_len] = 0;
    free(group_copy);
    opts = admin_opts(a, RD_KAFKA_ADMIN_OP_DESCRIBECONSUMERGROUPS, timeout, err, sizeof err);
    if (!opts)
        return errorf("admin_describe_group", err);
    {
        const char* groups[1] = {group};
        rd_kafka_DescribeConsumerGroups(a->rk, groups, 1, opts, a->queue);
    }
    rd_kafka_AdminOptions_destroy(opts);
    ev = admin_wait(a, timeout, "admin_describe_group", &fail);
    if (!ev)
        return fail;
    if (rd_kafka_event_type(ev) != RD_KAFKA_EVENT_DESCRIBECONSUMERGROUPS_RESULT) {
        rd_kafka_event_destroy(ev);
        return errorf("admin_describe_group: unexpected event", 0);
    } else {
        const rd_kafka_ConsumerGroupDescription_t** descs;
        size_t count = 0, j, mcount;
        aura_v f[7];
        const rd_kafka_ConsumerGroupDescription_t* d = 0;
        descs = rd_kafka_DescribeConsumerGroups_result_groups(
            rd_kafka_event_DescribeConsumerGroups_result(ev), &count);
        if (count > 0)
            d = descs[0];
        if (!d) {
            rd_kafka_event_destroy(ev);
            return errorf("admin_describe_group: no description", 0);
        }
        {
            const rd_kafka_error_t* e = rd_kafka_ConsumerGroupDescription_error(d);
            f[0] = g_host->make_int(e ? (int64_t)rd_kafka_error_code(e) : 0);
        }
        {
            const char* gid = rd_kafka_ConsumerGroupDescription_group_id(d);
            f[1] = g_host->make_string(gid ? gid : "", gid ? strlen(gid) : 0);
        }
        {
            const char* st = group_state_name(rd_kafka_ConsumerGroupDescription_state(d));
            f[2] = g_host->make_string(st, strlen(st));
        }
        {
            const char* as = rd_kafka_ConsumerGroupDescription_partition_assignor(d);
            f[3] = g_host->make_string(as ? as : "", as ? strlen(as) : 0);
        }
        mcount = rd_kafka_ConsumerGroupDescription_member_count(d);
        f[4] = g_host->make_int((int64_t)mcount);
        {
            aura_v* members = malloc(sizeof *members * (mcount ? mcount : 1));
            if (!members) {
                rd_kafka_event_destroy(ev);
                return errorf("admin_describe_group: out of memory", 0);
            }
            for (j = 0; j < mcount; ++j) {
                const rd_kafka_MemberDescription_t* m = rd_kafka_ConsumerGroupDescription_member(d, j);
                const char* cid = rd_kafka_MemberDescription_client_id(m);
                const char* mid = rd_kafka_MemberDescription_consumer_id(m);
                const char* host = rd_kafka_MemberDescription_host(m);
                aura_v mf[3];
                mf[0] = g_host->make_string(cid ? cid : "", cid ? strlen(cid) : 0);
                mf[1] = g_host->make_string(mid ? mid : "", mid ? strlen(mid) : 0);
                mf[2] = g_host->make_string(host ? host : "", host ? strlen(host) : 0);
                members[j] = g_host->make_vector(mf, 3);
            }
            f[5] = g_host->make_list(members, mcount);
            free(members);
        }
        {
            const rd_kafka_error_t* e = rd_kafka_ConsumerGroupDescription_error(d);
            const char* s = e ? rd_kafka_error_string(e) : "";
            f[6] = g_host->make_string(s ? s : "", s ? strlen(s) : 0);
        }
        {
            aura_v out = g_host->make_vector(f, 7);
            rd_kafka_event_destroy(ev);
            return out;
        }
    }
}

/* ── transactional producer (issue #12) ──────────────────────────────── */

static aura_v tx_error(rd_kafka_error_t* e, const char* who) {
    aura_v out;
    if (!e)
        return g_host->make_int(0);
    out = errorf(who, rd_kafka_error_string(e));
    rd_kafka_error_destroy(e);
    return out;
}

static aura_v k_tx_init(const aura_v* args, size_t nargs) {
    kclient* k;
    int64_t timeout = 60000;
    if (nargs != 2 || !(k = client_arg(args[0])) || k->consumer ||
        g_host->as_int(args[1], &timeout) != 0)
        return errorf("tx_init: expected producer, timeout-ms", 0);
    return tx_error(rd_kafka_init_transactions(k->rk, (int)timeout), "tx_init");
}

static aura_v k_tx_begin(const aura_v* args, size_t nargs) {
    kclient* k;
    if (nargs != 1 || !(k = client_arg(args[0])) || k->consumer)
        return errorf("tx_begin: expected producer", 0);
    return tx_error(rd_kafka_begin_transaction(k->rk), "tx_begin");
}

static aura_v k_tx_commit(const aura_v* args, size_t nargs) {
    kclient* k;
    int64_t timeout = 60000;
    if (nargs != 2 || !(k = client_arg(args[0])) || k->consumer ||
        g_host->as_int(args[1], &timeout) != 0)
        return errorf("tx_commit: expected producer, timeout-ms", 0);
    return tx_error(rd_kafka_commit_transaction(k->rk, (int)timeout), "tx_commit");
}

static aura_v k_tx_abort(const aura_v* args, size_t nargs) {
    kclient* k;
    int64_t timeout = 60000;
    if (nargs != 2 || !(k = client_arg(args[0])) || k->consumer ||
        g_host->as_int(args[1], &timeout) != 0)
        return errorf("tx_abort: expected producer, timeout-ms", 0);
    return tx_error(rd_kafka_abort_transaction(k->rk, (int)timeout), "tx_abort");
}

static aura_v k_tx_send_offsets(const aura_v* args, size_t nargs) {
    kclient* p;
    kclient* c;
    int64_t timeout = 60000;
    rd_kafka_topic_partition_list_t* assigned;
    rd_kafka_topic_partition_list_t* offsets;
    rd_kafka_consumer_group_metadata_t* md;
    rd_kafka_error_t* e;
    rd_kafka_resp_err_t rc;
    int i;
    aura_v out;
    if (nargs != 3 || !(p = client_arg(args[0])) || p->consumer || !(c = client_arg(args[1])) ||
        !c->consumer || g_host->as_int(args[2], &timeout) != 0)
        return errorf("tx_send_offsets: expected producer, consumer, timeout-ms", 0);
    assigned = 0;
    rc = rd_kafka_assignment(c->rk, &assigned);
    if (rc != RD_KAFKA_RESP_ERR_NO_ERROR || !assigned) {
        if (assigned)
            rd_kafka_topic_partition_list_destroy(assigned);
        return errorf("tx_send_offsets: assignment", rd_kafka_err2str(rc));
    }
    rc = rd_kafka_position(c->rk, assigned);
    if (rc != RD_KAFKA_RESP_ERR_NO_ERROR) {
        rd_kafka_topic_partition_list_destroy(assigned);
        return errorf("tx_send_offsets: position", rd_kafka_err2str(rc));
    }
    offsets = rd_kafka_topic_partition_list_new(assigned->cnt);
    for (i = 0; i < assigned->cnt; ++i) {
        if (assigned->elems[i].offset >= 0) {
            rd_kafka_topic_partition_t* t =
                rd_kafka_topic_partition_list_add(offsets, assigned->elems[i].topic,
                                                  assigned->elems[i].partition);
            t->offset = assigned->elems[i].offset;
        }
    }
    rd_kafka_topic_partition_list_destroy(assigned);
    if (offsets->cnt == 0) {
        rd_kafka_topic_partition_list_destroy(offsets);
        return errorf("tx_send_offsets: no consumed offsets", 0);
    }
    md = rd_kafka_consumer_group_metadata(c->rk);
    if (!md) {
        rd_kafka_topic_partition_list_destroy(offsets);
        return errorf("tx_send_offsets: consumer has no group metadata", 0);
    }
    e = rd_kafka_send_offsets_to_transaction(p->rk, offsets, md, (int)timeout);
    rd_kafka_consumer_group_metadata_destroy(md);
    rd_kafka_topic_partition_list_destroy(offsets);
    out = tx_error(e, "tx_send_offsets");
    return out;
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
    publish(reg, "admin_new", "(String) -> Handle:kafka-admin", 0, 0, k_admin_new);
    publish(reg, "admin_create_topic",
            "(Handle:kafka-admin String Int Int String Int) -> List", AURA_EXT_EFFECT_NETWORK,
            AURA_EXT_BLOCKING, k_admin_create_topic);
    publish(reg, "admin_delete_topic", "(Handle:kafka-admin String Int) -> List", AURA_EXT_EFFECT_NETWORK,
            AURA_EXT_BLOCKING, k_admin_delete_topic);
    publish(reg, "admin_alter_config",
            "(Handle:kafka-admin String String String Int) -> List", AURA_EXT_EFFECT_NETWORK,
            AURA_EXT_BLOCKING, k_admin_alter_config);
    publish(reg, "admin_describe_config",
            "(Handle:kafka-admin String String Int) -> List", AURA_EXT_EFFECT_NETWORK,
            AURA_EXT_BLOCKING, k_admin_describe_config);
    publish(reg, "admin_list_groups", "(Handle:kafka-admin Int) -> List", AURA_EXT_EFFECT_NETWORK,
            AURA_EXT_BLOCKING, k_admin_list_groups);
    publish(reg, "admin_describe_group", "(Handle:kafka-admin String Int) -> List",
            AURA_EXT_EFFECT_NETWORK, AURA_EXT_BLOCKING, k_admin_describe_group);
    publish(reg, "tx_init", "(Handle:kafka Int) -> Int", AURA_EXT_EFFECT_NETWORK, AURA_EXT_BLOCKING,
            k_tx_init);
    publish(reg, "tx_begin", "(Handle:kafka) -> Int", AURA_EXT_EFFECT_NETWORK, 0, k_tx_begin);
    publish(reg, "tx_commit", "(Handle:kafka Int) -> Int", AURA_EXT_EFFECT_NETWORK, AURA_EXT_BLOCKING,
            k_tx_commit);
    publish(reg, "tx_abort", "(Handle:kafka Int) -> Int", AURA_EXT_EFFECT_NETWORK, AURA_EXT_BLOCKING,
            k_tx_abort);
    publish(reg, "tx_send_offsets", "(Handle:kafka Handle:kafka Int) -> Int", AURA_EXT_EFFECT_NETWORK,
            AURA_EXT_BLOCKING, k_tx_send_offsets);
    return 0;
}
