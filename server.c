#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include <mysql/mysql.h>

#define PORT 8080
#define BACKLOG 64
#define BUFFER_SIZE 8192
#define DEFAULT_THREAD_COUNT 4
#define QUEUE_CAPACITY 256
#define DEFAULT_CACHE_CAP_BYTES (16ULL * 1024 * 1024)

typedef enum { HM_GET, HM_POST, HM_PUT, HM_DELETE, HM_UNKNOWN } http_method;
typedef struct {
    http_method method;
    char path[1024];
    char version[16];
    long content_length;
    int connection_close;
    size_t body_len;
    char *body;
    char *raw;
} http_request;

static void send_response(int fd, int status, const char *reason,
                          const char *ctype, const void *body, size_t blen,
                          int connection_close)
{
    char head[512];
    int n = snprintf(head, sizeof(head),
        "HTTP/1.1 %d %s\r\n"
        "Content-Type: %s\r\n"
        "Content-Length: %zu\r\n"
        "Connection: %s\r\n"
        "\r\n",
        status, reason, ctype ? ctype : "text/plain",
        blen, connection_close ? "close" : "keep-alive");
    send(fd, head, (size_t)n, 0);
    if (blen && body) send(fd, body, blen, 0);
}

static http_method parse_method_token(const char *t) {
    if (!t) return HM_UNKNOWN;
    if (!strcmp(t, "GET")) return HM_GET;
    if (!strcmp(t, "POST")) return HM_POST;
    if (!strcmp(t, "PUT")) return HM_PUT;
    if (!strcmp(t, "DELETE")) return HM_DELETE;
    return HM_UNKNOWN;
}
static int istarts_with(const char *s, const char *pfx) {
    size_t n = strlen(pfx);
    for (size_t i=0;i<n;i++) {
        char a = s[i], b = pfx[i];
        if (a >= 'A' && a <= 'Z') a = (char)(a - 'A' + 'a');
        if (b >= 'A' && b <= 'Z') b = (char)(b - 'A' + 'a');
        if (a != b) return 0;
    }
    return 1;
}
static int parse_http_request(int fd, http_request *req) {
    memset(req, 0, sizeof(*req));
    req->content_length = -1;
    char buf[BUFFER_SIZE];
    ssize_t nread = recv(fd, buf, sizeof(buf)-1, 0);
    if (nread <= 0) return -1;
    buf[nread] = '\0';
    req->raw = strndup(buf, (size_t)nread);

    char *hdr_end = strstr(buf, "\r\n\r\n");
    if (!hdr_end) { hdr_end = strstr(buf, "\n\n"); if (!hdr_end) return -1; }
    size_t header_len = (size_t)(hdr_end - buf) + 4;

    char *line_end = strstr(buf, "\r\n");
    if (!line_end) line_end = strstr(buf, "\n");
    if (!line_end) return -1;

    char request_line[2048];
    size_t rl = (size_t)(line_end - buf);
    if (rl >= sizeof(request_line)) return -1;
    memcpy(request_line, buf, rl); request_line[rl] = '\0';

    char *saveptr=NULL;
    char *m = strtok_r(request_line, " \t", &saveptr);
    char *p = strtok_r(NULL, " \t", &saveptr);
    char *v = strtok_r(NULL, " \t", &saveptr);
    if (!m || !p || !v) return -1;

    req->method = parse_method_token(m);
    strncpy(req->path, p, sizeof(req->path)-1);
    strncpy(req->version, v, sizeof(req->version)-1);

    char *hdr_cursor = line_end + ((line_end[0]=='\r' && line_end[1]=='\n') ? 2 : 1);
    while (hdr_cursor < buf + header_len - 2) {
        char *eol = strstr(hdr_cursor, "\r\n");
        if (!eol) eol = strstr(hdr_cursor, "\n");
        if (!eol) break;
        size_t len = (size_t)(eol - hdr_cursor);
        if (len == 0) break;
        char line[2048];
        if (len >= sizeof(line)) len = sizeof(line)-1;
        memcpy(line, hdr_cursor, len); line[len] = '\0';

        if (istarts_with(line, "Content-Length:")) {
            const char *q = line + strlen("Content-Length:");
            while (*q==' '||*q=='\t') q++;
            req->content_length = strtol(q, NULL, 10);
            if (req->content_length < 0) req->content_length = -1;
        } else if (istarts_with(line, "Connection:")) {
            const char *q = line + strlen("Connection:");
            while (*q==' '||*q=='\t') q++;
            if (!strncasecmp(q, "close", 5)) req->connection_close = 1;
        }
        hdr_cursor = eol + ((eol[0]=='\r' && eol[1]=='\n') ? 2 : 1);
    }

    char *body_start = hdr_end + 4;
    size_t inbuf_body = (size_t)((buf + nread) - body_start);
    if (req->content_length > 0) {
        req->body = (char*)malloc((size_t)req->content_length);
        req->body_len = 0;
        if (inbuf_body > 0) {
            size_t take = (size_t)req->content_length < inbuf_body ? (size_t)req->content_length : inbuf_body;
            memcpy(req->body, body_start, take); req->body_len += take;
        }
        while ((long)req->body_len < req->content_length) {
            ssize_t n = recv(fd, req->body + req->body_len,
                             (size_t)req->content_length - req->body_len, 0);
            if (n <= 0) break;
            req->body_len += (size_t)n;
        }
    }
    return 0;
}
static void free_http_request(http_request *req) {
    if (req->raw) free(req->raw);
    if (req->body) free(req->body);
    memset(req, 0, sizeof(*req));
}

static int url_decode(char *s) {
    char *o = s, *p = s;
    while (*p) {
        if (*p == '%') {
            if (!p[1] || !p[2]) return -1;
            int v = 0;
            char h1=p[1], h2=p[2];
            if      (h1>='0'&&h1<='9') v = (h1-'0')<<4;
            else if (h1>='A'&&h1<='F') v = (h1-'A'+10)<<4;
            else if (h1>='a'&&h1<='f') v = (h1-'a'+10)<<4;
            else return -1;
            if      (h2>='0'&&h2<='9') v |= (h2-'0');
            else if (h2>='A'&&h2<='F') v |= (h2-'A'+10);
            else if (h2>='a'&&h2<='f') v |= (h2-'a'+10);
            else return -1;
            *o++ = (char)v; p+=3;
        } else if (*p=='+') { *o++=' '; p++; }
        else { *o++=*p++; }
    }
    *o = '\0';
    return 0;
}
static int extract_key_from_path(const char *path, char *out, size_t outsz) {
    if (!path || path[0] != '/') return -1;
    const char *p = path + 1;
    if (*p == '\0') return -1;
    size_t i = 0;
    while (*p && *p != '/' && i + 1 < outsz) out[i++] = *p++;
    out[i] = '\0';
    if (*p != '\0' && *p != '?') return -1;
    return url_decode(out);
}

typedef struct {
    int buf[QUEUE_CAPACITY];
    int head, tail, size;
    pthread_mutex_t mtx;
    pthread_cond_t not_empty, not_full;
    int shutdown;
} fd_queue_t;

static void q_init(fd_queue_t *q){ q->head=q->tail=q->size=0; q->shutdown=0;
    pthread_mutex_init(&q->mtx,NULL);
    pthread_cond_init(&q->not_empty,NULL);
    pthread_cond_init(&q->not_full,NULL);
}
static void q_destroy(fd_queue_t *q){
    pthread_mutex_destroy(&q->mtx);
    pthread_cond_destroy(&q->not_empty);
    pthread_cond_destroy(&q->not_full);
}
static void q_push(fd_queue_t *q, int fd){
    pthread_mutex_lock(&q->mtx);
    while(q->size==QUEUE_CAPACITY && !q->shutdown)
        pthread_cond_wait(&q->not_full,&q->mtx);
    if(!q->shutdown){
        q->buf[q->tail]=fd; q->tail=(q->tail+1)%QUEUE_CAPACITY; q->size++;
        pthread_cond_signal(&q->not_empty);
    }
    pthread_mutex_unlock(&q->mtx);
}
static int q_pop(fd_queue_t *q, int *fd_out){
    pthread_mutex_lock(&q->mtx);
    while(q->size==0 && !q->shutdown)
        pthread_cond_wait(&q->not_empty,&q->mtx);
    if(q->size==0 && q->shutdown){ pthread_mutex_unlock(&q->mtx); return 0; }
    *fd_out=q->buf[q->head]; q->head=(q->head+1)%QUEUE_CAPACITY; q->size--;
    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->mtx);
    return 1;
}
static void q_signal_shutdown(fd_queue_t *q){
    pthread_mutex_lock(&q->mtx);
    q->shutdown=1;
    pthread_cond_broadcast(&q->not_empty);
    pthread_cond_broadcast(&q->not_full);
    pthread_mutex_unlock(&q->mtx);
}

static const char* env_or(const char* name, const char* defv){
    const char* v = getenv(name); return v ? v : defv;
}
static unsigned int env_port(const char* name, unsigned int defp){
    const char* v = getenv(name); if (!v || !*v) return defp;
    unsigned long p = strtoul(v, NULL, 10); return (unsigned int)p;
}
static unsigned long long env_ull(const char* name, unsigned long long defv){
    const char* v = getenv(name); if (!v || !*v) return defv;
    return strtoull(v, NULL, 10);
}

static __thread MYSQL* tls_mysql = NULL;

static int mysql_connect_thread() {
    if (tls_mysql) return 0;
    const char *host = env_or("DB_HOST", "localhost");
    const char *user = env_or("DB_USER", "root");
    const char *pass = env_or("DB_PASS", "");
    const char *db   = env_or("DB_NAME", "kvdb");
    const char *sock = getenv("DB_SOCKET");     // optional
    unsigned int port= env_port("DB_PORT", 3306);

    tls_mysql = mysql_init(NULL);
    if (!tls_mysql) return -1;
    unsigned int to = 5;
    mysql_options(tls_mysql, MYSQL_OPT_CONNECT_TIMEOUT, &to);
    if (!mysql_real_connect(tls_mysql, host, user, pass, db, port, sock, 0)) {
        fprintf(stderr, "MySQL connect failed: %s\n", mysql_error(tls_mysql));
        mysql_close(tls_mysql); tls_mysql=NULL; return -1;
    }
    return 0;
}
static void mysql_disconnect_thread() {
    if (tls_mysql) { mysql_close(tls_mysql); tls_mysql=NULL; }
}
static int mysql_bootstrap_schema() {
    MYSQL *m = mysql_init(NULL);
    if (!m) return -1;
    const char *host = env_or("DB_HOST", "localhost");
    const char *user = env_or("DB_USER", "root");
    const char *pass = env_or("DB_PASS", "");
    const char *db   = env_or("DB_NAME", "kvdb");
    const char *sock = getenv("DB_SOCKET");
    unsigned int port= env_port("DB_PORT", 3306);

    if (!mysql_real_connect(m, host, user, pass, NULL, port, sock, 0)) {
        fprintf(stderr, "MySQL bootstrap connect failed: %s\n", mysql_error(m));
        mysql_close(m); return -1;
    }
    char q1[256]; snprintf(q1, sizeof(q1), "CREATE DATABASE IF NOT EXISTS `%s`", db);
    if (mysql_query(m, q1) != 0) { fprintf(stderr, "Create DB failed: %s\n", mysql_error(m)); mysql_close(m); return -1; }
    if (mysql_select_db(m, db) != 0) { fprintf(stderr, "Use DB failed: %s\n", mysql_error(m)); mysql_close(m); return -1; }
    const char *q2 =
        "CREATE TABLE IF NOT EXISTS kv ("
        "  k VARBINARY(1024) PRIMARY KEY,"
        "  v LONGBLOB,"
        "  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"
        ") ENGINE=InnoDB";
    if (mysql_query(m, q2) != 0) { fprintf(stderr, "Create table failed: %s\n", mysql_error(m)); mysql_close(m); return -1; }
    mysql_close(m);
    return 0;
}

static int kv_get_db(const unsigned char *key, size_t klen, unsigned char **val_out, unsigned long *vlen_out) {
    if (mysql_connect_thread() != 0) return -1;
    MYSQL_STMT *stmt = mysql_stmt_init(tls_mysql);
    const char *sql = "SELECT v FROM kv WHERE k=?";
    if (!stmt || mysql_stmt_prepare(stmt, sql, (unsigned long)strlen(sql)) != 0) goto err;

    MYSQL_BIND bnd[1] = {0};
    unsigned long kL = (unsigned long)klen;
    bnd[0].buffer_type = MYSQL_TYPE_BLOB;
    bnd[0].buffer = (void*)key;
    bnd[0].buffer_length = kL;
    bnd[0].length = &kL;
    if (mysql_stmt_bind_param(stmt, bnd) != 0) goto err;
    if (mysql_stmt_execute(stmt) != 0) goto err;

    MYSQL_BIND rbnd[1]; memset(rbnd, 0, sizeof(rbnd));
    unsigned long len = 0;
    rbnd[0].buffer_type = MYSQL_TYPE_LONG_BLOB;
    rbnd[0].buffer = NULL;
    rbnd[0].buffer_length = 0;
    rbnd[0].length = &len;

    if (mysql_stmt_bind_result(stmt, rbnd) != 0) goto err;
    if (mysql_stmt_store_result(stmt) != 0) goto err;

    int fetch = mysql_stmt_fetch(stmt);
    if (fetch == MYSQL_NO_DATA) { mysql_stmt_free_result(stmt); mysql_stmt_close(stmt); return 1; }

    unsigned char *buf = (unsigned char*)malloc(len ? len : 1);
    if (!buf) goto err;
    rbnd[0].buffer = buf; rbnd[0].buffer_length = len;
    if (mysql_stmt_fetch_column(stmt, &rbnd[0], 0, 0) != 0) { free(buf); goto err; }

    *val_out = buf; *vlen_out = len;

    mysql_stmt_free_result(stmt);
    mysql_stmt_close(stmt);
    return 0;
err:
    if (stmt) { mysql_stmt_free_result(stmt); mysql_stmt_close(stmt); }
    return -1;
}
static int kv_insert_db(const unsigned char *key, size_t klen, const unsigned char *val, size_t vlen, int *conflict) {
    if (mysql_connect_thread() != 0) return -1;
    MYSQL_STMT *stmt = mysql_stmt_init(tls_mysql);
    const char *sql = "INSERT INTO kv (k, v) VALUES (?, ?)";
    if (!stmt || mysql_stmt_prepare(stmt, sql, (unsigned long)strlen(sql)) != 0) goto err;

    MYSQL_BIND bnd[2]; memset(bnd, 0, sizeof(bnd));
    unsigned long kL=(unsigned long)klen, vL=(unsigned long)vlen;
    bnd[0].buffer_type=MYSQL_TYPE_BLOB; bnd[0].buffer=(void*)key; bnd[0].length=&kL; bnd[0].buffer_length=kL;
    bnd[1].buffer_type=MYSQL_TYPE_LONG_BLOB; bnd[1].buffer=(void*)val; bnd[1].length=&vL; bnd[1].buffer_length=vL;

    if (mysql_stmt_bind_param(stmt, bnd) != 0) goto err;
    if (mysql_stmt_execute(stmt) != 0) {
        unsigned int ec = mysql_errno(tls_mysql);
        if (ec == 1062) { if (conflict) *conflict = 1; mysql_stmt_close(stmt); return 0; }
        goto err;
    }
    if (conflict) *conflict = 0;
    mysql_stmt_close(stmt);
    return 0;
err:
    if (stmt) mysql_stmt_close(stmt);
    return -1;
}
static int kv_update_db(const unsigned char *key, size_t klen, const unsigned char *val, size_t vlen, int *notfound) {
    if (mysql_connect_thread() != 0) return -1;
    MYSQL_STMT *stmt = mysql_stmt_init(tls_mysql);
    const char *sql = "UPDATE kv SET v=? WHERE k=?";
    if (!stmt || mysql_stmt_prepare(stmt, sql, (unsigned long)strlen(sql)) != 0) goto err;

    MYSQL_BIND bnd[2]; memset(bnd, 0, sizeof(bnd));
    unsigned long kL=(unsigned long)klen, vL=(unsigned long)vlen;
    bnd[0].buffer_type=MYSQL_TYPE_LONG_BLOB; bnd[0].buffer=(void*)val; bnd[0].length=&vL; bnd[0].buffer_length=vL;
    bnd[1].buffer_type=MYSQL_TYPE_BLOB;      bnd[1].buffer=(void*)key; bnd[1].length=&kL; bnd[1].buffer_length=kL;

    if (mysql_stmt_bind_param(stmt, bnd) != 0) goto err;
    if (mysql_stmt_execute(stmt) != 0) goto err;

    my_ulonglong affected = mysql_stmt_affected_rows(stmt);
    if (notfound) *notfound = (affected == 0);
    mysql_stmt_close(stmt);
    return 0;
err:
    if (stmt) mysql_stmt_close(stmt);
    return -1;
}
static int kv_delete_db(const unsigned char *key, size_t klen, int *notfound) {
    if (mysql_connect_thread() != 0) return -1;
    MYSQL_STMT *stmt = mysql_stmt_init(tls_mysql);
    const char *sql = "DELETE FROM kv WHERE k=?";
    if (!stmt || mysql_stmt_prepare(stmt, sql, (unsigned long)strlen(sql)) != 0) goto err;

    MYSQL_BIND bnd[1]; memset(bnd, 0, sizeof(bnd));
    unsigned long kL=(unsigned long)klen;
    bnd[0].buffer_type=MYSQL_TYPE_BLOB; bnd[0].buffer=(void*)key; bnd[0].length=&kL; bnd[0].buffer_length=kL;

    if (mysql_stmt_bind_param(stmt, bnd) != 0) goto err;
    if (mysql_stmt_execute(stmt) != 0) goto err;

    my_ulonglong affected = mysql_stmt_affected_rows(stmt);
    if (notfound) *notfound = (affected == 0);
    mysql_stmt_close(stmt);
    return 0;
err:
    if (stmt) mysql_stmt_close(stmt);
    return -1;
}

/* Interface */
typedef struct cache cache_t;
typedef struct cache_policy_vtbl {
    const char *name;
    void (*touch)(cache_t*, void* node);       // on hit/update
    void (*on_insert)(cache_t*, void* node);   // after insert
    void (*on_erase)(cache_t*, void* node);    // before free
    void* (*evict)(cache_t*);                  // returns node to evict, or NULL
} cache_policy_vtbl_t;

typedef struct cache_node {
    struct cache_node *hnext;      // hash chain
    struct cache_node *prev, *next;// policy list (LRU)
    uint64_t hash;
    unsigned char *key; size_t klen;
    unsigned char *val; size_t vlen;
} cache_node_t;

struct cache {
    cache_policy_vtbl_t vtbl;
    size_t nbuckets;
    cache_node_t **buckets;
    size_t size_bytes;             // sum of key+val sizes
    size_t capacity_bytes;
    // LRU pointers (head=MRU, tail=LRU)
    cache_node_t *head, *tail;
    pthread_mutex_t mtx;
};

static uint64_t fnv1a(const unsigned char *d, size_t n){
    uint64_t h = 1469598103934665603ULL;
    for (size_t i=0;i<n;i++){ h ^= d[i]; h *= 1099511628211ULL; }
    return h;
}
static cache_node_t* cache_lookup_node(cache_t* c, const unsigned char* k, size_t klen, uint64_t h, size_t b){
    cache_node_t *n = c->buckets[b];
    while (n){ if (n->hash==h && n->klen==klen && memcmp(n->key,k,klen)==0) return n; n=n->hnext; }
    return NULL;
}

static void lru_list_remove(cache_t* c, cache_node_t* n){
    if (!n) return;
    if (n->prev) n->prev->next = n->next; else c->head = n->next;
    if (n->next) n->next->prev = n->prev; else c->tail = n->prev;
    n->prev = n->next = NULL;
}
static void lru_list_push_front(cache_t* c, cache_node_t* n){
    n->prev = NULL; n->next = c->head;
    if (c->head) c->head->prev = n;
    c->head = n;
    if (!c->tail) c->tail = n;
}

static void lru_touch(cache_t* c, void* node){ (void)c; cache_node_t* n=(cache_node_t*)node; lru_list_remove(c,n); lru_list_push_front(c,n); }
static void lru_on_insert(cache_t* c, void* node){ lru_list_push_front(c, (cache_node_t*)node); }
static void lru_on_erase(cache_t* c, void* node){ (void)c; (void)node; }
static void* lru_evict(cache_t* c){ return c->tail; }

static cache_t* cache_create(size_t capacity_bytes, const char* policy_name){
    cache_t* c = (cache_t*)calloc(1, sizeof(cache_t));
    if (!c) return NULL;
    c->nbuckets = 4096;
    c->buckets = (cache_node_t**)calloc(c->nbuckets, sizeof(cache_node_t*));
    c->capacity_bytes = capacity_bytes ? capacity_bytes : DEFAULT_CACHE_CAP_BYTES;
    pthread_mutex_init(&c->mtx, NULL);

    (void)policy_name;
    c->vtbl.name = "LRU";
    c->vtbl.touch = lru_touch;
    c->vtbl.on_insert = lru_on_insert;
    c->vtbl.on_erase = lru_on_erase;
    c->vtbl.evict = lru_evict;

    return c;
}
static void cache_free_node(cache_node_t* n){
    if (!n) return;
    free(n->key);
    free(n->val);
    free(n);
}
static void cache_destroy(cache_t* c){
    if (!c) return;
    for (size_t i=0;i<c->nbuckets;i++){
        cache_node_t* n=c->buckets[i];
        while(n){ cache_node_t* nx=n->hnext; cache_free_node(n); n=nx; }
    }
    free(c->buckets);
    pthread_mutex_destroy(&c->mtx);
    free(c);
}
static void cache_evict_until_fit(cache_t* c, size_t add_bytes){
    while (c->size_bytes + add_bytes > c->capacity_bytes){
        cache_node_t* victim = (cache_node_t*)c->vtbl.evict(c);
        if (!victim) break;
        lru_list_remove(c, victim);
        size_t b = victim->hash & (c->nbuckets - 1);
        cache_node_t **pp = &c->buckets[b];
        while (*pp && *pp != victim) pp = &(*pp)->hnext;
        if (*pp) *pp = victim->hnext;
        c->size_bytes -= (victim->klen + victim->vlen);
        c->vtbl.on_erase(c, victim);
        cache_free_node(victim);
    }
}
static int cache_get(cache_t* c, const unsigned char* key, size_t klen, unsigned char** val_out, size_t* vlen_out){
    *val_out=NULL; *vlen_out=0;
    uint64_t h = fnv1a(key, klen);
    size_t b = h & (c->nbuckets - 1);
    pthread_mutex_lock(&c->mtx);
    cache_node_t* n = cache_lookup_node(c, key, klen, h, b);
    if (!n){ pthread_mutex_unlock(&c->mtx); return 0; }
    c->vtbl.touch(c, n);
    unsigned char* out = (unsigned char*)malloc(n->vlen ? n->vlen : 1);
    if (!out){ pthread_mutex_unlock(&c->mtx); return 0; }
    memcpy(out, n->val, n->vlen);
    *val_out = out; *vlen_out = n->vlen;
    pthread_mutex_unlock(&c->mtx);
    return 1;
}
static void cache_put(cache_t* c, const unsigned char* key, size_t klen, const unsigned char* val, size_t vlen){
    size_t cost = klen + vlen;
    if (cost > c->capacity_bytes) return; // too large; bypass cache
    uint64_t h = fnv1a(key, klen);
    size_t b = h & (c->nbuckets - 1);

    pthread_mutex_lock(&c->mtx);
    cache_node_t* n = cache_lookup_node(c, key, klen, h, b);
    if (n){
        c->size_bytes -= n->vlen;
        unsigned char* nv = (unsigned char*)malloc(vlen ? vlen : 1);
        if (!nv){ pthread_mutex_unlock(&c->mtx); return; }
        memcpy(nv, val, vlen);
        free(n->val); n->val = nv; n->vlen = vlen;
        c->size_bytes += vlen;
        c->vtbl.touch(c, n);
        cache_evict_until_fit(c, 0);
        pthread_mutex_unlock(&c->mtx);
        return;
    }
    cache_evict_until_fit(c, cost);
    cache_node_t* nn = (cache_node_t*)calloc(1, sizeof(cache_node_t));
    if (!nn){ pthread_mutex_unlock(&c->mtx); return; }
    nn->hash=h;
    nn->key=(unsigned char*)malloc(klen); if (!nn->key){ free(nn); pthread_mutex_unlock(&c->mtx); return; }
    memcpy(nn->key, key, klen); nn->klen=klen;
    nn->val=(unsigned char*)malloc(vlen ? vlen : 1); if (!nn->val){ free(nn->key); free(nn); pthread_mutex_unlock(&c->mtx); return; }
    memcpy(nn->val, val, vlen); nn->vlen=vlen;

    nn->hnext = c->buckets[b]; c->buckets[b] = nn;
    c->size_bytes += cost;
    c->vtbl.on_insert(c, nn);
    pthread_mutex_unlock(&c->mtx);
}
static void cache_delete(cache_t* c, const unsigned char* key, size_t klen){
    uint64_t h = fnv1a(key, klen);
    size_t b = h & (c->nbuckets - 1);
    pthread_mutex_lock(&c->mtx);
    cache_node_t **pp=&c->buckets[b], *n=*pp;
    while (n){
        if (n->hash==h && n->klen==klen && memcmp(n->key,key,klen)==0){
            *pp = n->hnext;
            lru_list_remove(c, n);
            c->size_bytes -= (n->klen + n->vlen);
            c->vtbl.on_erase(c, n);
            cache_free_node(n);
            pthread_mutex_unlock(&c->mtx);
            return;
        }
        pp = &n->hnext; n = n->hnext;
    }
    pthread_mutex_unlock(&c->mtx);
}

static cache_t* g_cache = NULL;

static void kv_handle_request(int fd, const http_request *req){
    char keystr[1024];
    if (extract_key_from_path(req->path, keystr, sizeof(keystr)) != 0) {
        const char msg[] = "{\"error\":\"invalid or empty key\"}\n";
        send_response(fd, 400, "Bad Request", "application/json", msg, sizeof(msg)-1, 1);
        return;
    }
    const unsigned char *k = (const unsigned char*)keystr;
    size_t klen = strlen(keystr);

    if (req->method == HM_GET) {
        // 1) cache
        unsigned char *v=NULL; size_t vlen=0;
        if (g_cache && cache_get(g_cache, k, klen, &v, &vlen)) {
            send_response(fd, 200, "OK", "application/octet-stream", NULL, vlen, 1);
            if (vlen) send(fd, v, vlen, 0);
            free(v);
            return;
        }
        // 2) DB
        unsigned char *dbv=NULL; unsigned long dblen=0;
        int rc = kv_get_db(k, klen, &dbv, &dblen);
        if (rc == 1) {
            const char msg[] = "{\"error\":\"not found\"}\n";
            send_response(fd, 404, "Not Found", "application/json", msg, sizeof(msg)-1, 1);
            return;
        } else if (rc != 0) {
            const char msg[] = "{\"error\":\"db error (get)\"}\n";
            send_response(fd, 500, "Internal Server Error", "application/json", msg, sizeof(msg)-1, 1);
            return;
        }
        // put into cache
        if (g_cache) cache_put(g_cache, k, klen, dbv, (size_t)dblen);
        send_response(fd, 200, "OK", "application/octet-stream", NULL, dblen, 1);
        if (dblen) send(fd, dbv, dblen, 0);
        free(dbv);
        return;
    }

    if (req->method == HM_POST) {
        if (req->content_length <= 0) {
            const char msg[] = "{\"error\":\"POST requires body\"}\n";
            send_response(fd, 411, "Length Required", "application/json", msg, sizeof(msg)-1, 1);
            return;
        }
        int conflict=0;
        if (kv_insert_db(k,klen,(const unsigned char*)req->body,req->body_len,&conflict) != 0) {
            const char msg[] = "{\"error\":\"db error (insert)\"}\n";
            send_response(fd, 500, "Internal Server Error", "application/json", msg, sizeof(msg)-1, 1);
            return;
        }
        if (conflict) {
            const char msg[] = "{\"error\":\"key exists\"}\n";
            send_response(fd, 409, "Conflict", "application/json", msg, sizeof(msg)-1, 1);
        } else {
            if (g_cache) cache_put(g_cache, k, klen, (const unsigned char*)req->body, req->body_len);
            const char msg[] = "{\"result\":\"created\"}\n";
            send_response(fd, 201, "Created", "application/json", msg, sizeof(msg)-1, 1);
        }
        return;
    }

    if (req->method == HM_PUT) {
        if (req->content_length <= 0) {
            const char msg[] = "{\"error\":\"PUT requires body\"}\n";
            send_response(fd, 411, "Length Required", "application/json", msg, sizeof(msg)-1, 1);
            return;
        }
        int notfound=0;
        if (kv_update_db(k,klen,(const unsigned char*)req->body,req->body_len,&notfound) != 0) {
            const char msg[] = "{\"error\":\"db error (update)\"}\n";
            send_response(fd, 500, "Internal Server Error", "application/json", msg, sizeof(msg)-1, 1);
            return;
        }
        if (notfound) {
            const char msg[] = "{\"error\":\"not found\"}\n";
            send_response(fd, 404, "Not Found", "application/json", msg, sizeof(msg)-1, 1);
        } else {
            if (g_cache) cache_put(g_cache, k, klen, (const unsigned char*)req->body, req->body_len);
            const char msg[] = "{\"result\":\"updated\"}\n";
            send_response(fd, 200, "OK", "application/json", msg, sizeof(msg)-1, 1);
        }
        return;
    }

    if (req->method == HM_DELETE) {
        int notfound=0;
        if (kv_delete_db(k,klen,&notfound) != 0) {
            const char msg[] = "{\"error\":\"db error (delete)\"}\n";
            send_response(fd, 500, "Internal Server Error", "application/json", msg, sizeof(msg)-1, 1);
            return;
        }
        if (g_cache) cache_delete(g_cache, k, klen);
        if (notfound) {
            const char msg[] = "{\"error\":\"not found\"}\n";
            send_response(fd, 404, "Not Found", "application/json", msg, sizeof(msg)-1, 1);
        } else {
            const char msg[] = "{\"result\":\"deleted\"}\n";
            send_response(fd, 200, "OK", "application/json", msg, sizeof(msg)-1, 1);
        }
        return;
    }

    const char msg[] = "{\"error\":\"method not allowed\"}\n";
    send_response(fd, 405, "Method Not Allowed", "application/json", msg, sizeof(msg)-1, 1);
}

static volatile sig_atomic_t g_stop = 0;
static fd_queue_t g_queue;

static void on_sigint(int signo){ (void)signo; g_stop = 1; }

static void handle_client(int client_fd){
    http_request req;
    if (parse_http_request(client_fd, &req) != 0) {
        const char msg[] = "{\"error\":\"bad request\"}\n";
        send_response(client_fd, 400, "Bad Request", "application/json", msg, sizeof(msg)-1, 1);
        close(client_fd);
        return;
    }
    if (strcmp(req.path, "/") == 0) {
        const char help[] =
            "{ \"kv\": {"
            "\"GET /<key>\": \"return value bytes (cache+db)\", "
            "\"POST /<key>\": \"create with body (write-through)\", "
            "\"PUT /<key>\": \"update with body (write-through)\", "
            "\"DELETE /<key>\": \"delete key (invalidate cache)\""
            "}, "
            "\"cache\": { \"policy\": \"LRU\", \"env\": [\"CACHE_CAP_BYTES\"] } }\n";
        send_response(client_fd, 200, "OK", "application/json", help, sizeof(help)-1, 1);
    } else {
        kv_handle_request(client_fd, &req);
    }
    free_http_request(&req);
    close(client_fd);
}

static void *worker_main(void *arg){
    (void)arg;
    mysql_thread_init();
    if (mysql_connect_thread() != 0) {
        fprintf(stderr, "Worker: MySQL connect failed.\n");
    }
    int fd;
    while(q_pop(&g_queue,&fd)){ handle_client(fd); }
    mysql_disconnect_thread();
    mysql_thread_end();
    return NULL;
}

int main(int argc, char **argv){
    int port = (argc>=2)? atoi(argv[1]) : PORT;
    int thread_count = (argc>=3)? atoi(argv[2]) : DEFAULT_THREAD_COUNT;

    if (mysql_library_init(0, NULL, NULL)) { fprintf(stderr, "mysql_library_init failed\n"); return 1; }
    if (mysql_bootstrap_schema() != 0) {
        fprintf(stderr, "Schema bootstrap warning: continuing (DB may already exist)\n");
    }

    // Cache init
    unsigned long long cap = env_ull("CACHE_CAP_BYTES", DEFAULT_CACHE_CAP_BYTES);
    const char* pol = env_or("CACHE_POLICY", "LRU");
    g_cache = cache_create((size_t)cap, pol);
    if (!g_cache) { fprintf(stderr, "cache_create failed\n"); return 1; }

    struct sigaction sa; memset(&sa,0,sizeof(sa));
    sa.sa_handler = on_sigint; sigemptyset(&sa.sa_mask); sa.sa_flags=0;
    sigaction(SIGINT, &sa, NULL);

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) { perror("socket"); return 1; }
    int opt=1; setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET; addr.sin_addr.s_addr = INADDR_ANY; addr.sin_port = htons(port);
    if (bind(server_fd,(struct sockaddr*)&addr,sizeof(addr))<0){ perror("bind"); return 1; }
    if (listen(server_fd, BACKLOG)<0){ perror("listen"); return 1; }

    printf("KV server on :%d, threads=%d, cache=%s cap=%llu bytes\n",
           port, thread_count, pol, (unsigned long long)cap);

    q_init(&g_queue);
    pthread_t *threads = calloc((size_t)thread_count, sizeof(pthread_t));
    for (int i=0;i<thread_count;i++){
        if (pthread_create(&threads[i], NULL, worker_main, NULL)!=0){
            perror("pthread_create"); return 1;
        }
    }

    while (!g_stop) {
        int cfd = accept(server_fd, NULL, NULL);
        if (cfd < 0) { if (errno == EINTR) break; perror("accept"); continue; }
        q_push(&g_queue, cfd);
    }

    q_signal_shutdown(&g_queue);
    close(server_fd);
    for (int i=0;i<thread_count;i++) pthread_join(threads[i], NULL);
    free(threads);
    q_destroy(&g_queue);
    cache_destroy(g_cache); g_cache=NULL;

    mysql_library_end();
    printf("Server stopped.\n");
    return 0;
}

